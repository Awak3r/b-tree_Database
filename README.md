# B-tree Database

Учебная файловая СУБД на C++20 с B-tree индексами, SQL-подобным языком и gRPC.

## Возможности

- Страничное хранение таблиц и индексов на диске.
- Поиск по B-tree, в том числе по диапазонам.
- Разбор и выполнение SQL-подобных запросов.
- CLI для выполнения запросов и SQL-скриптов.
- gRPC-сервер и клиент.

## Архитектура

```mermaid
flowchart TD
    CLI[CLI] --> SQL[SQL API]
    RPC[gRPC] --> SQL
    SQL --> L[Lexer]
    L --> P[Parser]
    P --> E[Executor]
    E --> S[Storage]
    E --> I[B-tree index]
    S --> F[(Файлы на диске)]
    I --> F
```

## Сборка и тесты

Требования: CMake 3.25+, компилятор с поддержкой C++20, Git и доступ к сети для загрузки зависимостей.

```sh
cmake -S dbms -B dbms/build
cmake --build dbms/build -j
ctest --test-dir dbms/build --output-on-failure
```

## Пример

```sql
CREATE DATABASE demo;
USE demo;
CREATE TABLE users (id INT INDEXED, name STRING);
INSERT INTO users (id, name) VALUE (1, "alice");
SELECT id, name FROM users WHERE id == 1;
```

Сохранить запросы в файл и передать его программе:

```sh
./dbms/build/prog demo.sql
```

Примеры сценариев находятся в [dbms/scripts](dbms/scripts).

## Структура

- [storage](dbms/include/dbms/storage) — страницы, записи, файловое хранилище.
- [index](dbms/include/dbms/index) — B-tree и управление индексами.
- [sql](dbms/src/sql) — лексер, парсер, исполнитель.
- [grpc](dbms/src/grpc) — сервер и клиент.
- [tests](dbms/tests) — GoogleTest, CLI и gRPC smoke-тест.
