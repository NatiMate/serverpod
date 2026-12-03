import 'dart:async';

import 'package:clock/clock.dart';
import 'package:meta/meta.dart';
import 'package:serverpod/protocol.dart';
import 'package:serverpod/serverpod.dart';
import 'package:serverpod_shared/log.dart' hide LogLevel;

import 'future_call_diagnostics_service.dart';
import 'future_call_retry_policy_serialization.dart';
import 'future_call_scanner.dart';
import 'serverpod_task_scheduler.dart';

/// A retry of a failed future call: the delay before it and the serialized
/// retry policy to save with it.
typedef _Retry = ({Duration delay, String serializedRetryPolicy});

/// A function that builds a [Session] for a [FutureCall].
///
/// [retryAttempt] is how many retries of the call have already run: 0 for the
/// first run, 1 for the first retry, and so on.
typedef FutureCallSessionBuilder =
    Session Function(String futureCallName, int retryAttempt);

/// A function that initializes a [FutureCall].
typedef InitializeFutureCall =
    void Function(
      FutureCall futureCall,
      String name,
    );

/// The [FutureCallManager] is responsible for managing and executing
/// [FutureCall]s in the [Serverpod] framework. A [FutureCall] is a task
/// that is scheduled to run at a specific time in the future. These tasks
/// are persistent, meaning they are stored in the database and will still
/// execute even if the server is restarted.
///
/// Key responsibilities of the [FutureCallManager]:
/// - Scheduling future calls with optional arguments.
/// - Cancelling scheduled future calls.
/// - Registering future call handlers.
/// - Monitoring and executing overdue future calls.
class FutureCallManager {
  final Session _internalSession;
  final Session _logSession;
  final FutureCallSessionBuilder _sessionBuilder;
  final InitializeFutureCall _initializeFutureCall;
  final FutureCallConfig _config;
  final SerializationManager _serializationManager;

  final _futureCalls = <String, InvokableFutureCall>{};
  final FutureCallDiagnosticsService _diagnosticsService;

  late final ServerpodTaskScheduler _scheduler;
  late final FutureCallScanner _scanner;
  final Duration _heartbeatInterval;

  /// Tracks whether start() was called but the scanner hasn't been started
  /// yet because there were no registered future calls at the time.
  bool _hasPendingStart = false;

  /// The claims this instance holds, keyed by claim id, with the id of the
  /// future call each one belongs to.
  ///
  /// A claim is held from the moment it is inserted until its future call has
  /// finished, or until a heartbeat finds that another instance took it over.
  final Map<int, int> _heldClaims = {};

  /// Sends one heartbeat for all [_heldClaims]. Only runs while a claim is
  /// held.
  Timer? _heartbeatTimer;

  /// Whether a heartbeat update is in flight, so a slow update is not
  /// overlapped by the next one.
  bool _isUpdatingHeartbeats = false;

  /// Creates a new [FutureCallManager]. Typically, this is instantiated
  /// internally by the [Serverpod].
  ///
  /// - [config]: Configuration for future calls, such as concurrency limits.
  /// - [serializationManager]: Handles serialization and deserialization of
  ///   objects passed to future calls.
  /// - [diagnosticsService]: Service for reporting errors and diagnostics.
  /// - [internalSession]: A session used internally for database operations.
  /// - [sessionProvider]: A function to create sessions for executing future calls.
  /// - [initializeFutureCall]: A function to initialize a [FutureCall] with its name.
  /// - [heartbeatInterval]: The interval for updating future call claims with a heartbeat
  /// to keep them alive. Defaults to 30 seconds.
  FutureCallManager(
    this._config,
    this._serializationManager, {
    required FutureCallDiagnosticsService diagnosticsService,
    required Session internalSession,
    required Session logSession,
    required FutureCallSessionBuilder sessionProvider,
    required InitializeFutureCall initializeFutureCall,
    Duration? heartbeatInterval,
  }) : _diagnosticsService = diagnosticsService,
       _internalSession = internalSession,
       _logSession = logSession,
       _sessionBuilder = sessionProvider,
       _initializeFutureCall = initializeFutureCall,
       _heartbeatInterval = heartbeatInterval ?? const Duration(minutes: 1) {
    _scheduler = ServerpodTaskScheduler(
      concurrencyLimit: _config.concurrencyLimit,
    );

    _scanner = FutureCallScanner(
      scanInterval: _config.scanInterval,
      shouldSkipScan: () => _scheduler.availableSlots == 0,
      claimAndDispatchDueEntries: () => _claimAndDispatchDueEntries(
        limit: _scheduler.availableSlots,
      ),
      diagnosticsService: _diagnosticsService,
    );
  }

  /// Cancels a [FutureCall] with the specified [identifier]. If no future
  /// call with the given identifier exists, this method has no effect.
  Future<void> cancelFutureCall(String identifier) async {
    var session = _internalSession;

    await FutureCallEntry.db.deleteWhere(
      session,
      where: (t) => t.identifier.equals(identifier),
    );
  }

  /// Registers a [FutureCall] with the manager. This associates a [FutureCall]
  /// implementation with a specific [name].
  ///
  /// Throws an exception if a future call with the same name is already registered.
  ///
  /// If [start] has been called previously but the scanner hasn't started yet
  /// (because there were no registered future calls), this will trigger the
  /// scanner to begin scanning for overdue future calls.
  void registerFutureCall(InvokableFutureCall futureCall, String name) {
    if (_futureCalls.containsKey(name)) {
      throw Exception('Added future call with duplicate name ($name)');
    }

    _initializeFutureCall(futureCall, name);

    _futureCalls[name] = futureCall;

    // If start() was called but we deferred starting the scanner,
    // start it now that we have a registered future call.
    if (_hasPendingStart) {
      _hasPendingStart = false;
      _scanner.start();
    }
  }

  /// Executes all scheduled future calls that are past their due date. This
  /// method scans the database for overdue tasks and processes them.
  ///
  /// If no future calls are registered, this method will skip processing
  /// and return immediately.
  Future<void> runScheduledFutureCalls() async {
    await _checkBrokenFutureCalls();
    if (_futureCalls.isEmpty) {
      log.info(
        'No future calls registered. Skipping processing.',
      );
      return;
    }

    log.info('Processing future calls.');

    // A single run has to execute every due call, so it claims all of them
    // and lets the scheduler queue what exceeds the concurrency limit. The
    // queued claims are kept alive by the heartbeat.
    try {
      await _claimAndDispatchDueEntries(limit: null);
    } catch (error, stackTrace) {
      const message =
          'Internal server error. Failed to claim future calls in future call manager.';
      _diagnosticsService.submitFrameworkException(
        error,
        stackTrace,
        message: message,
      );
      log.error(message, error: error, stackTrace: stackTrace);
    }

    await _scheduler.drain();
  }

  /// Schedules a [FutureCall] by its [name]. The call will execute at or
  /// after the specified [time]. Optionally, a [SerializableModel] can
  /// be passed as an argument to the call.
  ///
  /// - [name]: The name of the future call to schedule.
  /// - [object]: An optional argument to pass to the future call.
  /// - [time]: The time at which the future call should execute.
  /// - [serverId]: The ID of the server responsible for executing the call.
  /// - [identifier]: An optional unique identifier for the call, used for cancellation.
  /// - [scheduling]: An optional scheduling configuration for recurring calls.
  /// - [retryPolicy]: An optional policy for retrying the call when it fails.
  ///
  /// Throws an [ArgumentError] if [retryPolicy] is configured in a way that
  /// can't work, or if its class is not registered in the protocol.
  Future<void> scheduleFutureCall(
    String name,
    SerializableModel? object,
    DateTime time,
    String serverId,
    String? identifier, {
    FutureCallScheduling? scheduling,
    FutureCallRetryPolicy? retryPolicy,
  }) async {
    String? serialization;
    if (object != null) {
      serialization = SerializationManager.encode(object.toJson());
    }

    String? serializedRetryPolicy;
    if (retryPolicy != null) {
      retryPolicy.validate();
      serializedRetryPolicy = _encodeRetryPolicy(retryPolicy);
    }

    var entry = FutureCallEntry(
      name: name,
      serializedObject: serialization,
      time: time,
      serverId: serverId,
      identifier: identifier,
      scheduling: scheduling,
      serializedRetryPolicy: serializedRetryPolicy,
    );

    var session = _internalSession;
    await FutureCallEntry.db.insertRow(session, entry);
  }

  /// Starts the [FutureCallManager], enabling it to monitor the database
  /// for overdue future calls and execute them automatically.
  ///
  /// If no future calls are registered, the scanner will not start immediately.
  /// Instead, the scanner will be started when the first future call is
  /// registered via [registerFutureCall].
  Future<void> start() async {
    await _checkBrokenFutureCalls();
    if (_futureCalls.isNotEmpty) {
      _scanner.start();
    } else {
      _hasPendingStart = true;
    }
  }

  /// Stops the [FutureCallManager], preventing it from monitoring and
  /// executing overdue future calls.
  Future<void> stop({bool unregisterAll = false}) async {
    _hasPendingStart = false;
    await _scanner.stop();
    await _scheduler.drain();
    if (unregisterAll) _futureCalls.clear();
    _heldClaims.clear();
    _heartbeatTimer?.cancel();
    _heartbeatTimer = null;
  }

  /// Claims up to [limit] due future calls (all of them if [limit] is
  /// `null`) and dispatches the claimed ones to the task scheduler.
  ///
  /// Calls that already have a live claim are never touched, so a scan costs
  /// the same few statements no matter how many calls are running. A call
  /// whose claim went stale (its instance crashed or hangs) is claimed again
  /// after its stale claim has been deleted. No transaction is needed: the
  /// unique index on [FutureCallClaimEntry.futureCallId] decides which
  /// instance wins a call, and the loser's insert is skipped.
  Future<void> _claimAndDispatchDueEntries({required int? limit}) async {
    if (limit == 0) return;

    final registeredNames = _futureCalls.keys.toSet();
    if (registeredNames.isEmpty) return;

    final session = _internalSession;
    final now = DateTime.now().toUtc();

    // Release the claims of instances that stopped sending heartbeats, so
    // their calls are picked up below.
    await FutureCallClaimEntry.db.deleteWhere(
      session,
      where: (t) => t.lastHeartbeatTime < _staleClaimThreshold,
    );

    final claimedFutureCallIds = (await FutureCallClaimEntry.db.find(
      session,
    )).map((claim) => claim.futureCallId).nonNulls.toSet();

    Expression dueAndUnclaimed(FutureCallEntryTable t) =>
        claimedFutureCallIds.isEmpty
        ? t.time <= now
        : (t.time <= now) & t.id.notInSet(claimedFutureCallIds);

    final unregistered = await FutureCallEntry.db.find(
      session,
      where: (t) => dueAndUnclaimed(t) & t.name.notInSet(registeredNames),
    );
    for (final entry in unregistered) {
      _logSession.log(
        'Attempted to run a FutureCall that was not registered. This is likely due '
        'to changing a FutureCall method after it was scheduled, leading to an '
        'entry that no longer has a matching method. Entry: $entry',
        level: LogLevel.error,
      );
    }

    final candidates = await FutureCallEntry.db.find(
      session,
      where: (t) => dueAndUnclaimed(t) & t.name.inSet(registeredNames),
      orderBy: (t) => t.time,
      limit: limit,
    );
    if (candidates.isEmpty) return;

    final claims = await _insertClaims(candidates);
    final claimIdByFutureCallId = {
      for (final claim in claims) claim.futureCallId!: claim.id!,
    };

    final claimedEntries = await _rereadRetryableEntries(
      [
        for (final entry in candidates)
          if (claimIdByFutureCallId.containsKey(entry.id)) entry,
      ],
      claimIdByFutureCallId: claimIdByFutureCallId,
    );

    final callbacks = <TaskCallback>[];
    for (final entry in claimedEntries) {
      final claimId = claimIdByFutureCallId[entry.id]!;
      _holdClaim(claimId: claimId, futureCallId: entry.id!);
      final futureCall = _futureCalls[entry.name]!;
      callbacks.add(
        () => _runFutureCall(
          futureCallEntry: entry,
          claimId: claimId,
          futureCall: futureCall,
        ),
      );
    }

    await _scheduler.addTaskCallbacks(callbacks);
  }

  /// Inserts a claim for each of [entries] in one statement and returns the
  /// claims that were inserted. Entries another instance claimed in the
  /// meantime are skipped.
  Future<List<FutureCallClaimEntry>> _insertClaims(
    List<FutureCallEntry> entries,
  ) async {
    final heartbeat = DateTime.now().toUtc();
    final claims = [
      for (final entry in entries)
        FutureCallClaimEntry(
          futureCallId: entry.id,
          lastHeartbeatTime: heartbeat,
        ),
    ];

    try {
      return await FutureCallClaimEntry.db.insert(
        _internalSession,
        claims,
        ignoreConflicts: true,
      );
    } on DatabaseForeignKeyViolationException {
      // An entry was deleted after it was read, because it has already been
      // executed or because it was cancelled. That fails the whole batch, so
      // claim one by one and skip the deleted entries.
      final inserted = <FutureCallClaimEntry>[];
      for (final claim in claims) {
        try {
          inserted.addAll(
            await FutureCallClaimEntry.db.insert(
              _internalSession,
              [claim],
              ignoreConflicts: true,
            ),
          );
        } on DatabaseForeignKeyViolationException {
          continue;
        }
      }
      return inserted;
    }
  }

  /// Returns the claimed [entries] with every entry that has a retry policy
  /// read again, and releases the claims of those that are no longer due.
  ///
  /// A retry moves an entry to a later time, counts the failed attempt and
  /// releases the entry's claim. If another instance did that between reading
  /// the [entries] and claiming them, the claim was inserted for an entry
  /// that is not due anymore, and the copy that was read holds an outdated
  /// attempt count. The claim insert waits for the retry's transaction, so
  /// the entries read here are current.
  ///
  /// Entries without a retry policy are never retried, so they are returned
  /// as they are, and no query is made when none of the [entries] has one.
  Future<List<FutureCallEntry>> _rereadRetryableEntries(
    List<FutureCallEntry> entries, {
    required Map<int, int> claimIdByFutureCallId,
  }) async {
    final retryableIds = {
      for (final entry in entries)
        if (entry.serializedRetryPolicy != null) entry.id!,
    };
    if (retryableIds.isEmpty) return entries;

    final now = DateTime.now().toUtc();
    final dueRetryableEntries = {
      for (final entry in await FutureCallEntry.db.find(
        _internalSession,
        where: (t) => t.id.inSet(retryableIds) & (t.time <= now),
      ))
        entry.id!: entry,
    };

    final notDueClaimIds = {
      for (final id in retryableIds)
        if (!dueRetryableEntries.containsKey(id)) claimIdByFutureCallId[id]!,
    };
    if (notDueClaimIds.isNotEmpty) {
      await FutureCallClaimEntry.db.deleteWhere(
        _internalSession,
        where: (t) => t.id.inSet(notDueClaimIds),
      );
    }

    return [
      for (final entry in entries)
        if (entry.serializedRetryPolicy == null)
          entry
        else
          ?dueRetryableEntries[entry.id],
    ];
  }

  /// The ids of the claims this instance holds, for testing purposes.
  @visibleForTesting
  Set<int> get heldClaimIds => _heldClaims.keys.toSet();

  void _holdClaim({required int claimId, required int futureCallId}) {
    _heldClaims[claimId] = futureCallId;
    _heartbeatTimer ??= Timer.periodic(
      _heartbeatInterval,
      (_) => _updateHeartbeats(),
    );
  }

  void _releaseClaim(int claimId) {
    _heldClaims.remove(claimId);
    if (_heldClaims.isEmpty) {
      _heartbeatTimer?.cancel();
      _heartbeatTimer = null;
    }
  }

  /// Updates the heartbeat of every claim this instance holds in one
  /// statement.
  ///
  /// A claim that is no longer in the database was taken over by another
  /// instance after this one missed its heartbeats. It is released, so this
  /// instance stops keeping it alive.
  Future<void> _updateHeartbeats() async {
    if (_isUpdatingHeartbeats || _heldClaims.isEmpty) return;
    _isUpdatingHeartbeats = true;

    final claimIds = _heldClaims.keys.toSet();
    try {
      final updated = await FutureCallClaimEntry.db.updateWhere(
        _internalSession,
        where: (t) => t.id.inSet(claimIds),
        columnValues: (t) => [t.lastHeartbeatTime(DateTime.now().toUtc())],
      );

      final updatedIds = updated.map((claim) => claim.id).toSet();
      for (final claimId in claimIds.difference(updatedIds)) {
        // A call that finished or was rescheduled for a retry meanwhile has
        // already been released.
        if (!_heldClaims.containsKey(claimId)) continue;

        log.warning(
          'Lost the claim of future call ${_heldClaims[claimId]} to another '
          'instance; it may run twice.',
        );
        _releaseClaim(claimId);
      }
    } catch (error, stackTrace) {
      _diagnosticsService.submitFrameworkException(error, stackTrace);
    } finally {
      _isUpdatingHeartbeats = false;
    }
  }

  /// Threshold for considering future call claims as stale.
  /// Claims with [FutureCallClaimEntry.lastHeartbeatTime]
  /// that are older than this threshold are considered stale.
  DateTime get _staleClaimThreshold {
    return DateTime.now().toUtc().subtract(
      _heartbeatInterval * 3,
    );
  }

  /// Runs a [FutureCallEntry] and completes when the future call is completed.
  ///
  /// The call has already been claimed with [claimId] by
  /// [_claimAndDispatchDueEntries].
  Future<void> _runFutureCall({
    required FutureCallEntry futureCallEntry,
    required int claimId,
    required InvokableFutureCall<SerializableModel> futureCall,
  }) async {
    // Retries of a recurring call must not schedule another occurrence. The
    // first run already did.
    if (futureCallEntry.failedAttempts == 0) {
      try {
        await _scheduleNextRecurringCallIfNeeded(futureCallEntry);
      } catch (error, stackTrace) {
        // Keep the entry and stop the heartbeat: the claim goes stale and the
        // call, including its rescheduling, is run again.
        _releaseClaim(claimId);
        _diagnosticsService.submitFrameworkException(error, stackTrace);
        return;
      }
    }

    final futureCallSession = _sessionBuilder(
      futureCallEntry.name,
      futureCallEntry.failedAttempts,
    );

    var keepEntry = false;
    try {
      dynamic object;
      if (futureCallEntry.serializedObject != null) {
        object = _serializationManager.decode(
          futureCallEntry.serializedObject!,
          futureCall.dataType,
        );
      }

      await futureCall.invoke(futureCallSession, object);
      await futureCallSession.close();
    } catch (error, stackTrace) {
      _diagnosticsService.submitCallException(
        error,
        stackTrace,
        session: futureCallSession,
      );

      keepEntry = await _retryIfNeeded(
        futureCallEntry: futureCallEntry,
        claimId: claimId,
        futureCall: futureCall,
        futureCallSession: futureCallSession,
        error: error,
        stackTrace: stackTrace,
      );

      await futureCallSession.close(error: error, stackTrace: stackTrace);
    } finally {
      _releaseClaim(claimId);
      if (!keepEntry) {
        await FutureCallEntry.db.deleteWhere(
          _internalSession,
          where: (t) => t.id.equals(futureCallEntry.id),
        );
      }
    }
  }

  /// Schedules a retry of [futureCallEntry], which failed with [error], if
  /// its retry policy asks for one.
  ///
  /// Returns `true` when the entry must be kept: either a retry was scheduled,
  /// or saving the retry failed, in which case the claim goes stale and the
  /// same attempt runs again later. Returns `false` when the call is not
  /// retried and its entry can be deleted.
  Future<bool> _retryIfNeeded({
    required FutureCallEntry futureCallEntry,
    required int claimId,
    required FutureCall futureCall,
    required Session futureCallSession,
    required Object error,
    required StackTrace stackTrace,
  }) async {
    final serializedRetryPolicy = futureCallEntry.serializedRetryPolicy;
    if (serializedRetryPolicy == null) return false;

    final retry = await _decideRetry(
      futureCallEntry: futureCallEntry,
      futureCall: futureCall,
      futureCallSession: futureCallSession,
      serializedRetryPolicy: serializedRetryPolicy,
      context: FutureCallRetryContext(
        error: error,
        stackTrace: stackTrace,
        retryAttempt: futureCallEntry.failedAttempts,
      ),
    );
    if (retry == null) return false;

    return _saveRetry(
      futureCallEntry: futureCallEntry,
      claimId: claimId,
      futureCallSession: futureCallSession,
      retry: retry,
    );
  }

  /// Asks [futureCall] and its retry policy whether the failed
  /// [futureCallEntry] is retried.
  ///
  /// Returns the retry to save, or `null` when the call is not retried. An
  /// error from `shouldRetry` or from the policy, including one when saving
  /// the policy's state, is reported and means the call is not retried.
  Future<_Retry?> _decideRetry({
    required FutureCallEntry futureCallEntry,
    required FutureCall futureCall,
    required Session futureCallSession,
    required String serializedRetryPolicy,
    required FutureCallRetryContext context,
  }) async {
    try {
      if (!await futureCall.shouldRetry(futureCallSession, context)) {
        futureCallSession.log(
          'Future call ${futureCallEntry.name} failed and is not retried, '
          'because shouldRetry returned false.',
          level: LogLevel.info,
        );
        return null;
      }

      final policy = _decodeRetryPolicy(serializedRetryPolicy);
      final delay = policy.nextDelay(context);
      if (delay == null) {
        futureCallSession.log(
          'Future call ${futureCallEntry.name} failed and is not retried '
          'again. It gave up after ${context.retryAttempt} retries.',
          level: LogLevel.error,
        );
        return null;
      }

      // Serialized here rather than when the retry is saved, so that a
      // policy that can't be serialized stops the retries instead of failing
      // the same attempt over and over.
      return (delay: delay, serializedRetryPolicy: _encodeRetryPolicy(policy));
    } catch (policyError, policyStackTrace) {
      _diagnosticsService.submitCallException(
        policyError,
        policyStackTrace,
        session: futureCallSession,
      );
      futureCallSession.log(
        'Deciding whether to retry future call ${futureCallEntry.name} '
        'failed, so the call is not retried.',
        level: LogLevel.error,
        exception: policyError,
        stackTrace: policyStackTrace,
      );
      return null;
    }
  }

  /// Saves [retry] for [futureCallEntry] and releases the entry's claim
  /// [claimId].
  ///
  /// Returns `true` when the entry must be kept, which is also the case when
  /// saving fails: the claim then goes stale and the same attempt runs again
  /// later. Returns `false` when the entry was cancelled while the call ran.
  Future<bool> _saveRetry({
    required FutureCallEntry futureCallEntry,
    required int claimId,
    required Session futureCallSession,
    required _Retry retry,
  }) async {
    final nextTime = clock.now().toUtc().add(retry.delay);
    final retryAttempt = futureCallEntry.failedAttempts + 1;

    // Stop keeping the claim alive before it is deleted below, so that a
    // heartbeat does not take the deleted claim for one another instance
    // took over.
    _releaseClaim(claimId);

    try {
      final retried = await _rescheduleAndReleaseClaim(
        futureCallEntry: futureCallEntry,
        nextTime: nextTime,
        retryAttempt: retryAttempt,
        serializedRetryPolicy: retry.serializedRetryPolicy,
      );

      if (retried) {
        futureCallSession.log(
          'Future call ${futureCallEntry.name} failed and is retried at '
          '$nextTime (retry $retryAttempt).',
          level: LogLevel.warning,
        );
      }
      return retried;
    } catch (saveError, saveStackTrace) {
      _diagnosticsService.submitFrameworkException(
        saveError,
        saveStackTrace,
        message:
            'Failed to schedule a retry of future call '
            '${futureCallEntry.name}. The same attempt runs again once its '
            'claim is stale.',
      );
      return true;
    }
  }

  /// Moves [futureCallEntry] to [nextTime] with [retryAttempt] failed
  /// attempts and [serializedRetryPolicy], and releases its claim, in one
  /// transaction.
  ///
  /// Returns `false` if the entry no longer exists, because it was cancelled
  /// while the call ran.
  Future<bool> _rescheduleAndReleaseClaim({
    required FutureCallEntry futureCallEntry,
    required DateTime nextTime,
    required int retryAttempt,
    required String serializedRetryPolicy,
  }) {
    return _internalSession.db.transaction((transaction) async {
      final updated = await FutureCallEntry.db.updateWhere(
        _internalSession,
        where: (t) => t.id.equals(futureCallEntry.id),
        columnValues: (t) => [
          t.time(nextTime),
          t.failedAttempts(retryAttempt),
          t.serializedRetryPolicy(serializedRetryPolicy),
        ],
        transaction: transaction,
      );

      if (updated.isEmpty) return false;

      await FutureCallClaimEntry.db.deleteWhere(
        _internalSession,
        where: (t) => t.futureCallId.equals(futureCallEntry.id),
        transaction: transaction,
      );
      return true;
    });
  }

  /// Serializes [policy] with its class name, so that it can be loaded with
  /// [_decodeRetryPolicy].
  String _encodeRetryPolicy(FutureCallRetryPolicy policy) {
    return runWithRetryPolicySerialization(
      _serializationManager,
      () => _serializationManager.encodeWithType(policy),
    );
  }

  /// Loads a retry policy serialized by [_encodeRetryPolicy].
  ///
  /// Throws if the policy can't be loaded, or isn't a retry policy.
  FutureCallRetryPolicy _decodeRetryPolicy(String serializedRetryPolicy) {
    return runWithRetryPolicySerialization(_serializationManager, () {
      var retryPolicy = _serializationManager.decodeWithType(
        serializedRetryPolicy,
      );
      if (retryPolicy is! FutureCallRetryPolicy) {
        throw FormatException(
          'Not a retry policy: ${retryPolicy.runtimeType}',
        );
      }
      return retryPolicy;
    });
  }

  /// Returns the next time the [futureCallEntry] should run
  /// if it is a recurring future call.
  /// Otherwise, returns null.
  DateTime? _getNextRecurringRunTime(FutureCallEntry futureCallEntry) {
    var scheduling = futureCallEntry.scheduling;
    if (scheduling == null) return null;

    switch (scheduling) {
      case CronFutureCallScheduling(cron: var cron):
        return Cron.parse(cron).nextTime();
      case IntervalFutureCallScheduling(
        interval: var interval,
        start: var start,
      ):
        final now = clock.now().toUtc();
        final startTime = start ?? futureCallEntry.time;
        final difference = now.difference(startTime);
        final count = (difference.inMilliseconds / interval.inMilliseconds)
            .ceil();
        return startTime.add(interval * count);
    }
  }

  /// Schedules [futureCallEntry] for its next recurring run.
  /// This method does nothing if [futureCallEntry] is not recurring.
  Future<void> _scheduleNextRecurringCallIfNeeded(
    FutureCallEntry futureCallEntry,
  ) async {
    final nextRunTime = _getNextRecurringRunTime(futureCallEntry);
    if (futureCallEntry.scheduling == null || nextRunTime == null) return;

    await FutureCallEntry.db.insertRow(
      _internalSession,
      futureCallEntry.copyWith(id: null, time: nextRunTime),
    );
  }

  /// Returns `true` if the server is configured to check for broken
  /// future calls or if the server can perform a default check.
  ///
  /// The server can perform a default check for broken future calls
  /// if the amount of future calls in the database
  /// is less than [threshold].
  Future<bool> _canCheckBrokenFutureCalls({
    int threshold = 1000,
  }) async {
    if (_config.checkBrokenCalls != null) {
      return _config.checkBrokenCalls!;
    }

    final count = await FutureCallEntry.db.count(
      _internalSession,
      limit: threshold,
    );

    if (count >= threshold) {
      _logSession.log(
        'Skipping automatic check for broken future calls due to high number of future calls in the database. '
        'Enable FutureCallConfig.checkBrokenCalls to always perform the check, regardless of the number of future calls. '
        'Optionally enable FutureCallConfig.deleteBrokenCalls to automatically delete broken future calls.',
        level: LogLevel.warning,
      );
    }

    return count < threshold;
  }

  /// Checks the database for broken future calls.
  /// Broken future calls include unregistered calls and
  /// those with stored inputs that cannot be deserialized.
  ///
  /// If [FutureCallConfig.deleteBrokenCalls] is enabled,
  /// the broken future calls are deleted.
  ///
  /// The check will not happen if
  /// [FutureCallConfig.checkBrokenCalls] is disabled.
  Future<void> _checkBrokenFutureCalls() async {
    if (!await _canCheckBrokenFutureCalls()) return;

    List<FutureCallEntry> unregisteredCalls = [];
    List<FutureCallEntry> brokenCalls = [];
    final entries = await FutureCallEntry.db.find(_internalSession);

    final buffer = StringBuffer();

    for (final entry in entries) {
      final futureCall = _futureCalls[entry.name];
      if (futureCall == null) {
        unregisteredCalls.add(entry);
        buffer.writeln('Unregistered future call: $entry');
      } else {
        final error = _canDecodeFutureCallSerializedData(
          futureCallEntry: entry,
          futureCall: futureCall,
        );

        if (error != null) {
          brokenCalls.add(entry);
          buffer.writeln(
            'Future call failed deserialization. Error: $error. Entry: $entry',
          );
        } else {
          final retryPolicyError = _canDecodeRetryPolicy(entry);
          if (retryPolicyError != null) {
            brokenCalls.add(entry);
            buffer.writeln(
              'Future call retry policy failed deserialization. '
              'Error: $retryPolicyError. Entry: $entry',
            );
          }
        }
      }
    }
    if (buffer.isNotEmpty) {
      _logSession.log(buffer.toString(), level: LogLevel.warning);
    }

    final allCalls = unregisteredCalls + brokenCalls;

    if (_config.deleteBrokenCalls && allCalls.isNotEmpty) {
      final deletedEntries = await FutureCallEntry.db.delete(
        _internalSession,
        allCalls,
      );
      _logSession.log(
        'Deleted ${deletedEntries.length}/${allCalls.length} broken future calls.',
      );
    }
  }

  /// Returns `null` if [futureCallEntry]'s stored serializedObject
  /// can be deserialized for [futureCall]'s data type.
  /// Otherwise, the error is returned.
  String? _canDecodeFutureCallSerializedData({
    required FutureCallEntry futureCallEntry,
    required FutureCall<SerializableModel> futureCall,
  }) {
    try {
      if (futureCallEntry.serializedObject != null) {
        _serializationManager.decode(
          futureCallEntry.serializedObject!,
          futureCall.dataType,
        );
      }
      return null;
    } catch (e) {
      return e.toString();
    }
  }

  /// Returns `null` if [futureCallEntry] has no retry policy or its stored
  /// retry policy can be loaded. Otherwise, the error is returned.
  String? _canDecodeRetryPolicy(FutureCallEntry futureCallEntry) {
    final serializedRetryPolicy = futureCallEntry.serializedRetryPolicy;
    if (serializedRetryPolicy == null) return null;

    try {
      _decodeRetryPolicy(serializedRetryPolicy);
      return null;
    } catch (e) {
      return e.toString();
    }
  }
}
