import 'package:analyzer/dart/analysis/utilities.dart';
import 'package:path/path.dart' as path;
import 'package:serverpod_cli/src/generator/dart/server_code_generator.dart';
import 'package:serverpod_cli/src/generator/types.dart';
import 'package:test/test.dart';

import '../../../test_util/builders/generator_config_builder.dart';
import '../../../test_util/builders/model_class_definition_builder.dart';
import '../../../test_util/builders/serializable_entity_field_definition_builder.dart';
import '../../../test_util/compilation_unit_helpers.dart';

const projectName = 'example_project';
const generator = DartServerCodeGenerator();

void main() {
  const testClassName = 'Example';
  const testClassFileName = 'example';
  const tableName = 'example_table';
  var expectedFilePath = path.join(
    'lib',
    'src',
    'generated',
    '$testClassFileName.dart',
  );

  var extraEnum = parseType(
    'package:shared/shared.dart:Topic',
    extraClasses: null,
  ).asExtraEnum;
  var plainExtraClass = parseType(
    'package:shared/shared.dart:Payload',
    extraClasses: null,
  );

  group(
    'Given a table class with fields whose types are an extra class marked as '
    'extra enum and an unmarked extra class, when generating code',
    () {
      var config = GeneratorConfigBuilder()
          .withName(projectName)
          .withExtraClasses([extraEnum, plainExtraClass])
          .build();

      var models = [
        ModelClassDefinitionBuilder()
            .withClassName(testClassName)
            .withFileName(testClassFileName)
            .withTableName(tableName)
            .withField(
              FieldDefinitionBuilder()
                  .withName('topic')
                  .withType(extraEnum)
                  .build(),
            )
            .withField(
              FieldDefinitionBuilder()
                  .withName('maybeTopic')
                  .withType(extraEnum.asNullable)
                  .build(),
            )
            .withField(
              FieldDefinitionBuilder()
                  .withName('payload')
                  .withType(plainExtraClass)
                  .build(),
            )
            .build(),
      ];

      late final codeMap = generator.generateSerializableModelsCode(
        models: models,
        config: config,
      );

      late final tableClass = CompilationUnitHelpers.tryFindClassDeclaration(
        parseString(content: codeMap[expectedFilePath]!).unit,
        name: '${testClassName}Table',
      )!;

      late final tableSource = tableClass.toSource();

      test('then the extra enum field is declared as a typed ColumnEnum.', () {
        expect(
          tableSource,
          matches(RegExp(r'late final \w+\.ColumnEnum<\w+\.Topic> topic;')),
        );
        expect(
          tableSource,
          matches(
            RegExp(r'late final \w+\.ColumnEnum<\w+\.Topic> maybeTopic;'),
          ),
        );
      });

      test('then the extra enum field is initialized by name.', () {
        expect(
          tableSource,
          matches(
            RegExp(
              r"topic = \w+\.ColumnEnum\('topic', this, "
              r'\w+\.EnumSerialization\.byName\)',
            ),
          ),
        );
        expect(
          tableSource,
          matches(
            RegExp(
              r"maybeTopic = \w+\.ColumnEnum\('maybeTopic', this, "
              r'\w+\.EnumSerialization\.byName\)',
            ),
          ),
        );
      });

      test('then the unmarked extra class is still a ColumnSerializable.', () {
        expect(
          tableSource,
          matches(
            RegExp(
              r'late final \w+\.ColumnSerializable<\w+\.Payload> payload;',
            ),
          ),
        );
      });
    },
  );
}
