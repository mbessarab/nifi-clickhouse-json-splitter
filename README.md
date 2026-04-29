# NiFi ClickHouse JSON Splitter

Кастомный bundle для Apache NiFi 1.24: процессор `SaveRawDataToClickHouse` режет указанный JSON-массив в теле FlowFile по чанкам и отправляет вставку в ClickHouse через **HTTP API** (`INSERT ... FORMAT JSONEachRow`).

## Структура каталога

| Путь | Назначение |
|------|------------|
| [`pom.xml`](pom.xml) | Корневой Maven parent (версии NiFi/Jackson/JUnit). |
| [`nifi-clickhouse-json-splitter-processors/`](nifi-clickhouse-json-splitter-processors/) | JAR-модуль с процессором, вспомогательными классами и unit-тестами. |
| `…/src/main/java/com/example/nifi/clickhouse/` | Реализация (`SaveRawDataToClickHouse`, HTTP-клиент, парсер JDBC URL, стриминговый splitter JSON и т.д.). |
| `…/src/main/resources/META-INF/services/org.apache.nifi.processor.Processor` | Регистрация процессора для NiFi SPI. |
| [`nifi-clickhouse-json-splitter-nar/`](nifi-clickhouse-json-splitter-nar/) | NAR-модуль: упаковка процессора в `*.nar` для установки в NiFi. |
| После сборки | `nifi-clickhouse-json-splitter-nar/target/*.nar` |

## Требования

- JDK **11** (как baseline для NiFi 1.24).
- Maven **3.x**.

## Сборка

Из корня репозитория:

```bash
mvn clean install -f nifi-clickhouse-json-splitter/pom.xml
```

Артефакт NAR:

```
nifi-clickhouse-json-splitter/nifi-clickhouse-json-splitter-nar/target/nifi-clickhouse-json-splitter-nar-*.nar
```

## Тесты

Только процессоры (unit + локальный HTTP из тестов):

```bash
mvn verify -f nifi-clickhouse-json-splitter/pom.xml
```

Или узко:

```bash
mvn test -f nifi-clickhouse-json-splitter/nifi-clickhouse-json-splitter-processors/pom.xml
```

## Установка в NiFi

1. Собрать или скопировать `*.nar` на сервер NiFi.
2. Положить файл в каталог расширений NiFi (часто `lib/` или профильным путём, зависит от деплоя).
3. Перезапустить NiFi (или дождаться hot-reload, если он настроен).
4. В UI добавить процессор класса **`com.example.nifi.clickhouse.SaveRawDataToClickHouse`** (имя может отображаться короче после регистрации).
