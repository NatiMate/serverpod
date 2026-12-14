import 'package:serverpod_cli/src/database/create_definition.dart';
import 'package:serverpod_cli/src/generator/types.dart';
import 'package:serverpod_database/serverpod_database.dart';
import 'package:test/test.dart';

import '../../test_util/builders/model_class_definition_builder.dart';
import '../../test_util/builders/serializable_entity_field_definition_builder.dart';

void main() {
  const tableName = 'example';
  var extraClass = parseType(
    'package:shared/shared.dart:Topic',
    extraClasses: null,
  );

  DatabaseDefinition databaseDefinitionFor(TypeDefinition type) {
    var model = ModelClassDefinitionBuilder()
        .withTableName(tableName)
        .withField(
          FieldDefinitionBuilder().withName('topic').withType(type).build(),
        )
        .build();
    return createDatabaseDefinitionFromModels([model], tableName, []);
  }

  test(
    'Given a persisted field whose type is an extra class marked as extra enum, '
    'when creating a database definition, '
    'then the column is a text column.',
    () {
      var column = databaseDefinitionFor(
        extraClass.asExtraEnum,
      ).findTableNamed(tableName)!.findColumnNamed('topic')!;

      expect(column.columnType, ColumnType.text);
      expect(column.isNullable, isFalse);
    },
  );

  test(
    'Given a persisted nullable field whose type is an extra class marked as '
    'extra enum, '
    'when creating a database definition, '
    'then the column is a nullable text column.',
    () {
      var column = databaseDefinitionFor(
        extraClass.asExtraEnum.asNullable,
      ).findTableNamed(tableName)!.findColumnNamed('topic')!;

      expect(column.columnType, ColumnType.text);
      expect(column.isNullable, isTrue);
    },
  );

  test(
    'Given a persisted field whose type is an extra class not marked as extra '
    'enum, '
    'when creating a database definition, '
    'then the column is a json column.',
    () {
      var column = databaseDefinitionFor(
        extraClass,
      ).findTableNamed(tableName)!.findColumnNamed('topic')!;

      expect(column.columnType, ColumnType.json);
    },
  );
}
