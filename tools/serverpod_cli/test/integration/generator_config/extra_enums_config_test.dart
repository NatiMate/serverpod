import 'package:path/path.dart' as path;
import 'package:serverpod_cli/src/config/config.dart';
import 'package:serverpod_cli/src/config/experimental_feature.dart';
import 'package:serverpod_service_client/serverpod_service_client.dart';
import 'package:source_span/source_span.dart';
import 'package:test/test.dart';
import 'package:test_descriptor/test_descriptor.dart' as d;

void main() {
  setUpAll(() {
    CommandLineExperimentalFeatures.initialize([]);
  });

  Future<GeneratorConfig> loadConfig() => GeneratorConfig.load(
    serverRootDir: path.join(d.sandbox, 'project', 'my_project_server'),
    interactive: false,
  );

  test(
    'Given extraEnums entries that are also listed in extraClasses, '
    'when loading GeneratorConfig, '
    'then those extra classes are stored by name and the others are unchanged.',
    () async {
      await _createMockServerpodProject(
        generatorYamlContent: '''
type: server
extraClasses:
  - package:shared/shared.dart:Payload
  - package:shared/shared.dart:Topic
  - package:shared/shared.dart:Diet
extraEnums:
  - package:shared/shared.dart:Topic
  - package:shared/shared.dart:Diet
''',
      ).create();

      var config = await loadConfig();

      expect(
        config.extraClasses.map((c) => c.className),
        ['Payload', 'Topic', 'Diet'],
      );
      var byName = {for (var c in config.extraClasses) c.className: c};
      expect(byName['Payload']!.extraEnumSerialization, isNull);
      expect(byName['Payload']!.columnType, 'ColumnSerializable');
      for (var name in ['Topic', 'Diet']) {
        expect(byName[name]!.extraEnumSerialization, EnumSerialization.byName);
        expect(byName[name]!.columnType, 'ColumnEnum');
        expect(byName[name]!.databaseType, 'text');
        expect(byName[name]!.customClass, isTrue);
        expect(byName[name]!.url, 'package:shared/shared.dart');
      }
    },
  );

  test(
    'Given no extraEnums, '
    'when loading GeneratorConfig, '
    'then no extra class is stored as an enum.',
    () async {
      await _createMockServerpodProject(
        generatorYamlContent: '''
type: server
extraClasses:
  - package:shared/shared.dart:Topic
''',
      ).create();

      var config = await loadConfig();

      expect(config.extraClasses.single.extraEnumSerialization, isNull);
    },
  );

  test(
    'Given an extraEnums entry that is not listed in extraClasses, '
    'when loading GeneratorConfig, '
    'then a SourceSpanFormatException is thrown.',
    () async {
      await _createMockServerpodProject(
        generatorYamlContent: '''
type: server
extraClasses:
  - package:shared/shared.dart:Topic
extraEnums:
  - package:shared/shared.dart:Diet
''',
      ).create();

      await expectLater(
        loadConfig(),
        throwsA(
          isA<SourceSpanFormatException>().having(
            (e) => e.message,
            'message',
            '\'extraEnums\' entry "package:shared/shared.dart:Diet" must also '
                'be listed in \'extraClasses\'.',
          ),
        ),
      );
    },
  );

  test(
    'Given an extraEnums entry with the same class name as an extra class '
    'from another package, '
    'when loading GeneratorConfig, '
    'then a SourceSpanFormatException is thrown.',
    () async {
      await _createMockServerpodProject(
        generatorYamlContent: '''
type: server
extraClasses:
  - package:shared/shared.dart:Topic
extraEnums:
  - package:other/other.dart:Topic
''',
      ).create();

      await expectLater(
        loadConfig(),
        throwsA(isA<SourceSpanFormatException>()),
      );
    },
  );

  test(
    'Given extraEnums that is not a list, '
    'when loading GeneratorConfig, '
    'then a SourceSpanFormatException is thrown.',
    () async {
      await _createMockServerpodProject(
        generatorYamlContent: '''
type: server
extraClasses:
  - package:shared/shared.dart:Topic
extraEnums: package:shared/shared.dart:Topic
''',
      ).create();

      await expectLater(
        loadConfig(),
        throwsA(
          isA<SourceSpanFormatException>().having(
            (e) => e.message,
            'message',
            'Failed to load \'extraEnums\' config',
          ),
        ),
      );
    },
  );
}

d.DirectoryDescriptor _createMockServerpodProject({
  required String generatorYamlContent,
}) {
  const projectName = 'my_project';
  return d.dir('project', [
    d.dir('${projectName}_server', [
      d.file('pubspec.yaml', '''
name: ${projectName}_server
dependencies:
  serverpod: ^2.0.0
'''),
      d.dir('lib', [
        d.dir('src', [
          d.dir('protocol', []),
        ]),
      ]),
      d.dir('.dart_tool', [
        d.file('package_config.json', '''
{
  "configVersion": 2,
  "packages": [
    {
      "name": "${projectName}_server",
      "rootUri": "../",
      "packageUri": "lib/"
    },
    {
      "name": "serverpod",
      "rootUri": "../.pub-cache/hosted/pub.dev/serverpod-2.0.0",
      "packageUri": "lib/"
    }
  ]
}
'''),
      ]),
      d.dir('config', [
        d.file('generator.yaml', generatorYamlContent),
      ]),
    ]),
    d.dir('${projectName}_client', [
      d.file('pubspec.yaml', '''
name: ${projectName}_client
dependencies:
  serverpod_client: ^2.0.0
'''),
      d.dir('lib', [
        d.dir('src', [
          d.dir('protocol', []),
        ]),
      ]),
    ]),
  ]);
}
