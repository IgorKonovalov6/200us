#pragma once
#include <cstddef>

// Общее число участников обмена: сервер с ID 0 и клиенты с ID от 1 до NODE_COUNT - 1.
// Для всех компьютеров используется одно и то же значение этой константы.
constexpr int NODE_COUNT = 3;
static_assert(NODE_COUNT >= 2 && NODE_COUNT <= 256, "NODE_COUNT must be 2..256: node ID is sent in one byte");

// Параметры, которые можно задать в конфигурационном файле. Значения по умолчанию совпадают
// с прежними константами программы, поэтому без файла поведение не меняется.
struct Config {
    char group[16] = "239.10.0.1";   // адрес multicast-группы
    int port = 5000;                 // порт группы
    int loss_timeout_ms = 10;        // ожидание недостающих пакетов сервером
    int silence_timeout_s = 5;       // тишина, после которой узлы считаются остановленными
    int start_timeout_s = 60;        // ожидание первого пакета клиентом
    char csv[256] = "";              // путь к CSV; пустая строка - имя по умолчанию node<ID>.csv
};

// Разбирает текст конфигурации формата "ключ = значение" (комментарии начинаются с #).
// Данные не обязаны оканчиваться нулём. При ошибке возвращает false и записывает причину в *error.
bool razbor_nastroek(const char* data, std::size_t size, Config& out, const char** error);

// Читает файл целиком (не более 64 КБ) и разбирает его через razbor_nastroek.
bool chtenie_nastroek(const char* path, Config& out, const char** error);
