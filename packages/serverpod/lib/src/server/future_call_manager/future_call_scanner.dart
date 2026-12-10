import 'dart:async';

import 'package:serverpod_shared/log.dart';

import 'future_call_diagnostics_service.dart';

/// Callback that claims the due future calls and dispatches the claimed ones
/// for execution.
typedef ClaimAndDispatchDueEntries = Future<void> Function();

/// A function that determines whether the scanner should skip the scan.
/// If true, the scanner will not scan the database.
typedef ShouldSkipScan = bool Function();

/// Periodically triggers claiming and dispatching of overdue future calls.
///
/// The scanner only owns the timing: it skips a scan while the previous one is
/// still running or while no call can be started, and reports database
/// errors. Which calls are claimed is decided by the future call manager.
class FutureCallScanner {
  final FutureCallDiagnosticsService _diagnosticReporting;

  Timer? _timer;

  final Duration _scanInterval;

  final ShouldSkipScan _shouldSkipScan;
  final ClaimAndDispatchDueEntries _claimAndDispatchDueEntries;

  bool _isStopping = false;

  var _scanCompleter = Completer<void>()..complete();

  /// Creates a new [FutureCallScanner].
  ///
  /// The [scanInterval] is the interval at which the scanner will scan the
  /// database for overdue future calls.
  ///
  /// The [shouldSkipScan] is a callback that determines whether the scanner
  /// should skip the scan. If it returns true, the scanner will not scan the
  /// database.
  ///
  /// The [claimAndDispatchDueEntries] is a callback that claims the overdue
  /// future calls in the database and dispatches the claimed ones.
  ///
  /// The [diagnosticsService] is used to report any errors that occur during
  /// the scan.
  FutureCallScanner({
    required Duration scanInterval,
    required ShouldSkipScan shouldSkipScan,
    required ClaimAndDispatchDueEntries claimAndDispatchDueEntries,
    required FutureCallDiagnosticsService diagnosticsService,
  }) : _scanInterval = scanInterval,
       _shouldSkipScan = shouldSkipScan,
       _claimAndDispatchDueEntries = claimAndDispatchDueEntries,
       _diagnosticReporting = diagnosticsService;

  /// Claims overdue future calls and queues them for execution.
  Future<void> scanFutureCallEntries() async {
    if (_isStopping || !_scanCompleter.isCompleted || _shouldSkipScan()) {
      return;
    }

    _scanCompleter = Completer<void>();

    try {
      await _claimAndDispatchDueEntries();
    } catch (error, stackTrace) {
      // Most likely we lost connection to the database
      var message =
          'Internal server error. Failed to connect to database in future call manager.';

      _diagnosticReporting.submitFrameworkException(
        error,
        stackTrace,
        message: message,
      );

      log.error(
        message,
        error: error,
        stackTrace: stackTrace,
      );
    }

    _scanCompleter.complete();
  }

  /// Starts the task scanner, which will scan the database for overdue future
  /// calls at the given interval.
  void start() {
    if (_timer != null) {
      return;
    }

    _timer = Timer.periodic(
      _scanInterval,
      (_) => scanFutureCallEntries(),
    );
  }

  /// Stops the task scanner.
  Future<void> stop() async {
    _isStopping = true;

    _timer?.cancel();

    await _scanCompleter.future;
  }
}
