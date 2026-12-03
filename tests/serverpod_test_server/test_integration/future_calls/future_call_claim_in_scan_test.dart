// Scenarios for claiming future calls during the scan: a scan only claims as
// many calls as can start, never touches calls that are already claimed, and
// keeps every held claim alive with one heartbeat.
// ignore_for_file: invalid_use_of_visible_for_testing_member
import 'dart:async';

import 'package:serverpod/protocol.dart' show FutureCallEntry;
import 'package:serverpod/serverpod.dart';
import 'package:serverpod/src/generated/future_call_claim_entry.dart';
import 'package:serverpod_test_server/src/generated/simple_data.dart';
import 'package:test/test.dart';

import '../test_tools/serverpod_test_tools.dart';
import '../utils/future_call_manager_builder.dart';

/// A future call where each invocation is identified by [SimpleData.num] and
/// waits for [release] before it returns.
class _GatedFutureCall extends FutureCall<SimpleData>
    implements InvokableFutureCall<SimpleData> {
  final _gates = <int, Completer<void>>{};
  final started = <int>[];
  final completed = <int>[];

  Completer<void> _gateFor(int num) =>
      _gates.putIfAbsent(num, () => Completer<void>());

  void release(int num) {
    final gate = _gateFor(num);
    if (!gate.isCompleted) gate.complete();
  }

  void releaseAll() => _gates.keys.toList().forEach(release);

  @override
  Future<void> invoke(Session session, SimpleData? object) async {
    final num = object!.num;
    started.add(num);
    await _gateFor(num).future;
    completed.add(num);
  }
}

Future<void> waitUntil(
  FutureOr<bool> Function() condition, {
  required String description,
  Duration timeout = const Duration(seconds: 20),
  Duration pollInterval = const Duration(milliseconds: 10),
}) async {
  final deadline = DateTime.now().add(timeout);

  while (!await condition()) {
    if (DateTime.now().isAfter(deadline)) {
      fail('Timed out after $timeout waiting for $description.');
    }

    await Future.delayed(pollInterval);
  }
}

Future<void> _insertDueEntries(
  Session session, {
  required String name,
  required int count,
}) async {
  for (var num = 0; num < count; num++) {
    await FutureCallEntry.db.insertRow(
      session,
      FutureCallEntry(
        name: name,
        serializedObject: SerializationManager.encode(
          SimpleData(num: num).toJson(),
        ),
        // Older entries first, so they are claimed first.
        time: DateTime.now().toUtc().subtract(Duration(seconds: count - num)),
        serverId: '1',
      ),
    );
  }
}

void main() {
  withServerpod(
    'Given a FutureCallManager with a concurrency limit of 2 and 5 due FutureCalls',
    rollbackDatabase: RollbackDatabase.disabled,
    (sessionBuilder, _) {
      const testCallName = 'claim-in-scan-limited';
      const dueCount = 5;
      const concurrencyLimit = 2;

      late Session session;
      late FutureCallManager futureCallManager;
      late _GatedFutureCall testCall;

      setUp(() async {
        session = sessionBuilder.build();
        testCall = _GatedFutureCall();

        futureCallManager =
            FutureCallManagerBuilder.fromTestSessionBuilder(
                  sessionBuilder,
                )
                .withConfig(
                  FutureCallConfig(
                    concurrencyLimit: concurrencyLimit,
                    scanInterval: const Duration(milliseconds: 1),
                  ),
                )
                .build();
        futureCallManager.registerFutureCall(testCall, testCallName);

        await _insertDueEntries(session, name: testCallName, count: dueCount);
      });

      tearDown(() async {
        testCall.releaseAll();
        await futureCallManager.stop(unregisterAll: true);
        await FutureCallEntry.db.deleteWhere(
          session,
          where: (entry) => entry.name.equals(testCallName),
        );
        await session.close();
      });

      group('when started', () {
        setUp(() async {
          await futureCallManager.start();
          await waitUntil(
            () => testCall.started.length == concurrencyLimit,
            description: 'the first FutureCalls to start',
          );
          // Give the scanner many intervals to claim more than it may.
          await Future.delayed(const Duration(milliseconds: 200));
        });

        test(
          'then only as many FutureCalls are claimed as can run',
          () async {
            final claims = await FutureCallClaimEntry.db.find(session);
            expect(claims, hasLength(concurrencyLimit));
            expect(futureCallManager.heldClaimIds, hasLength(concurrencyLimit));
            expect(testCall.started, [0, 1]);
          },
        );

        test(
          'then the remaining FutureCalls are claimed as slots free up '
          'and every FutureCall runs exactly once',
          () async {
            for (var num = 0; num < dueCount; num++) {
              await waitUntil(
                () => testCall.started.contains(num),
                description: 'FutureCall $num to start',
              );
              testCall.release(num);
            }

            await waitUntil(
              () async =>
                  await FutureCallEntry.db.count(
                    session,
                    where: (entry) => entry.name.equals(testCallName),
                  ) ==
                  0,
              description: 'all FutureCalls to be processed',
            );

            expect(testCall.completed..sort(), [0, 1, 2, 3, 4]);
            expect(await FutureCallClaimEntry.db.find(session), isEmpty);
            expect(futureCallManager.heldClaimIds, isEmpty);
          },
        );
      });
    },
  );

  withServerpod(
    'Given a FutureCallManager running a long running FutureCall',
    rollbackDatabase: RollbackDatabase.disabled,
    (sessionBuilder, _) {
      const testCallName = 'claim-in-scan-running';

      late Session session;
      late FutureCallManager futureCallManager;
      late _GatedFutureCall testCall;

      setUp(() async {
        session = sessionBuilder.build();
        testCall = _GatedFutureCall();

        futureCallManager =
            FutureCallManagerBuilder.fromTestSessionBuilder(
                  sessionBuilder,
                )
                .withConfig(
                  FutureCallConfig(
                    concurrencyLimit: null,
                    scanInterval: const Duration(milliseconds: 1),
                  ),
                )
                .build();
        futureCallManager.registerFutureCall(testCall, testCallName);

        await _insertDueEntries(session, name: testCallName, count: 1);
        await futureCallManager.start();
        await waitUntil(
          () => testCall.started.contains(0),
          description: 'the FutureCall to start',
        );
      });

      tearDown(() async {
        testCall.releaseAll();
        await futureCallManager.stop(unregisterAll: true);
        await FutureCallEntry.db.deleteWhere(
          session,
          where: (entry) => entry.name.equals(testCallName),
        );
        await session.close();
      });

      test(
        'when the scanner keeps scanning, '
        'then the claim of the running FutureCall is left untouched',
        () async {
          final claimsBefore = await FutureCallClaimEntry.db.find(session);
          expect(claimsBefore, hasLength(1));

          await Future.delayed(const Duration(milliseconds: 200));

          final claimsAfter = await FutureCallClaimEntry.db.find(session);
          expect(claimsAfter, hasLength(1));
          expect(claimsAfter.single.id, claimsBefore.single.id);
          expect(
            claimsAfter.single.lastHeartbeatTime,
            claimsBefore.single.lastHeartbeatTime,
          );
          expect(testCall.started, [0]);
        },
      );
    },
  );

  withServerpod(
    'Given a FutureCallManager running two long running FutureCalls',
    rollbackDatabase: RollbackDatabase.disabled,
    (sessionBuilder, _) {
      const testCallName = 'claim-in-scan-heartbeat';
      const heartbeatInterval = Duration(milliseconds: 100);

      late Session session;
      late FutureCallManager futureCallManager;
      late _GatedFutureCall testCall;

      setUp(() async {
        session = sessionBuilder.build();
        testCall = _GatedFutureCall();

        futureCallManager =
            FutureCallManagerBuilder.fromTestSessionBuilder(
                  sessionBuilder,
                )
                .withConfig(
                  FutureCallConfig(
                    concurrencyLimit: null,
                    scanInterval: const Duration(milliseconds: 1),
                  ),
                )
                .withHeartbeatInterval(heartbeatInterval)
                .build();
        futureCallManager.registerFutureCall(testCall, testCallName);

        await _insertDueEntries(session, name: testCallName, count: 2);
        await futureCallManager.start();
        await waitUntil(
          () => testCall.started.length == 2,
          description: 'both FutureCalls to start',
        );
      });

      tearDown(() async {
        testCall.releaseAll();
        await futureCallManager.stop(unregisterAll: true);
        await FutureCallEntry.db.deleteWhere(
          session,
          where: (entry) => entry.name.equals(testCallName),
        );
        await session.close();
      });

      test(
        'when the heartbeat interval passes, '
        'then the heartbeat of both claims is updated',
        () async {
          final initial = {
            for (final claim in await FutureCallClaimEntry.db.find(session))
              claim.id!: claim.lastHeartbeatTime,
          };
          expect(initial, hasLength(2));

          await waitUntil(
            () async {
              final claims = await FutureCallClaimEntry.db.find(session);
              return claims.length == 2 &&
                  claims.every(
                    (claim) => claim.lastHeartbeatTime.isAfter(
                      initial[claim.id]!,
                    ),
                  );
            },
            description: 'the heartbeat of both claims to be updated',
          );
        },
      );

      test(
        'when the FutureCalls complete one after the other, '
        'then their claims are released one after the other',
        () async {
          expect(futureCallManager.heldClaimIds, hasLength(2));

          testCall.release(0);
          await waitUntil(
            () => futureCallManager.heldClaimIds.length == 1,
            description: 'the first claim to be released',
          );

          testCall.release(1);
          await waitUntil(
            () => futureCallManager.heldClaimIds.isEmpty,
            description: 'the second claim to be released',
          );
        },
      );
    },
  );
}
