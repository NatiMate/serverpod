import 'package:serverpod_cli/src/generator/types.dart';
import 'package:serverpod_service_client/serverpod_service_client.dart';
import 'package:test/test.dart';

void main() {
  TypeDefinition extraClass() => parseType(
    'package:shared/shared.dart:Topic',
    extraClasses: null,
  );

  group('Given an extra class marked as extra enum', () {
    late var type = extraClass().asExtraEnum;

    test('then it is stored by name.', () {
      expect(type.extraEnumSerialization, EnumSerialization.byName);
      expect(type.persistedEnumSerialization, EnumSerialization.byName);
    });

    test('then its database type is text.', () {
      expect(type.databaseType, 'text');
      expect(type.databaseTypeEnum, 'text');
    });

    test('then its column type is ColumnEnum.', () {
      expect(type.columnType, 'ColumnEnum');
      expect(type.isColumnEnum, isTrue);
      expect(type.isColumnSerializable, isFalse);
    });

    test('then it stays a custom class and not a model enum.', () {
      expect(type.customClass, isTrue);
      expect(type.isEnumType, isFalse);
      expect(type.className, 'Topic');
      expect(type.url, 'package:shared/shared.dart');
    });

    test('then the flag survives asNullable and asNonNullable.', () {
      expect(type.asNullable.extraEnumSerialization, EnumSerialization.byName);
      expect(type.asNullable.nullable, isTrue);
      expect(
        type.asNullable.asNonNullable.extraEnumSerialization,
        EnumSerialization.byName,
      );
    });

    test('then the flag survives asNamedRecordField.', () {
      expect(
        type.asNamedRecordField('topic').extraEnumSerialization,
        EnumSerialization.byName,
      );
    });

    test('then the flag survives applyProtocolReferences.', () {
      var resolved = type.applyProtocolReferences([]);
      expect(resolved.extraEnumSerialization, EnumSerialization.byName);
      expect(resolved.columnType, 'ColumnEnum');
      expect(resolved.databaseType, 'text');
    });

    test(
      'when parsing a nullable field type with it as extra class, '
      'then the parsed type is a nullable ColumnEnum.',
      () {
        var parsed = parseType('Topic?', extraClasses: [type]);
        expect(parsed.nullable, isTrue);
        expect(parsed.columnType, 'ColumnEnum');
        expect(parsed.databaseType, 'text');
      },
    );

    test(
      'when parsing a List of it, '
      'then the list is still a json ColumnSerializable.',
      () {
        var parsed = parseType('List<Topic>', extraClasses: [type]);
        expect(parsed.columnType, 'ColumnSerializable');
        expect(parsed.databaseType, 'json');
        expect(
          parsed.generics.single.extraEnumSerialization,
          EnumSerialization.byName,
        );
      },
    );
  });

  group('Given an extra class that is not marked as extra enum', () {
    late var type = extraClass();

    test('then it is a json ColumnSerializable.', () {
      expect(type.extraEnumSerialization, isNull);
      expect(type.persistedEnumSerialization, isNull);
      expect(type.databaseType, 'json');
      expect(type.columnType, 'ColumnSerializable');
      expect(type.isColumnEnum, isFalse);
    });
  });
}
