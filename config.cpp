#include "config.h"

#include <arpa/inet.h>

#include <cstdio>
#include <cstring>

namespace {
constexpr std::size_t MAX_CONFIG_SIZE = 64 * 1024;

bool eto_probel(char c) { return c == ' ' || c == '\t' || c == '\r'; }

// Разбирает неотрицательное десятичное число без знака и пробелов, значение не больше max.
bool razbor_chisla(const char* s, std::size_t len, int max, int& out) {
    if (len == 0) return false;
    long long value = 0;
    for (std::size_t i = 0; i < len; ++i) {
        if (s[i] < '0' || s[i] > '9') return false;
        value = value * 10 + (s[i] - '0');
        if (value > max) return false;
    }
    out = static_cast<int>(value);
    return true;
}

bool sravnenie_strok(const char* s, std::size_t len, const char* word) {
    return std::strlen(word) == len && std::memcmp(s, word, len) == 0;
}

bool oshibka_nastroek(const char** error, const char* message) {
    if (error != nullptr) *error = message;
    return false;
}
}  // namespace

bool razbor_nastroek(const char* data, std::size_t size, Config& out, const char** error) {
    if (error != nullptr) *error = nullptr;
    if (data == nullptr && size != 0) return oshibka_nastroek(error, "no data");
    if (size > MAX_CONFIG_SIZE) return oshibka_nastroek(error, "config file is too large");
    if (size != 0 && std::memchr(data, '\0', size) != nullptr) return oshibka_nastroek(error, "NUL byte in config");
    Config cfg = out;
    std::size_t pos = 0;
    while (pos < size) {
        // Границы очередной строки [begin, end) без перевода строки.
        const char* begin = data + pos;
        const void* newline = std::memchr(begin, '\n', size - pos);
        const char* end = newline != nullptr ? static_cast<const char*>(newline) : data + size;
        pos = static_cast<std::size_t>(end - data) + 1;

        while (begin < end && eto_probel(*begin)) ++begin;
        while (end > begin && eto_probel(end[-1])) --end;
        if (begin == end || *begin == '#') continue;

        const char* eq = static_cast<const char*>(std::memchr(begin, '=', static_cast<std::size_t>(end - begin)));
        if (eq == nullptr) return oshibka_nastroek(error, "line without '='");
        const char* key_end = eq;
        while (key_end > begin && eto_probel(key_end[-1])) --key_end;
        const char* value = eq + 1;
        while (value < end && eto_probel(*value)) ++value;
        const std::size_t key_len = static_cast<std::size_t>(key_end - begin);
        const std::size_t value_len = static_cast<std::size_t>(end - value);

        if (sravnenie_strok(begin, key_len, "group")) {
            if (value_len == 0 || value_len >= sizeof(cfg.group)) return oshibka_nastroek(error, "bad group address");
            char text[sizeof(cfg.group)];
            std::memcpy(text, value, value_len);
            text[value_len] = '\0';
            in_addr addr{};
            if (inet_pton(AF_INET, text, &addr) != 1) return oshibka_nastroek(error, "bad group address");
            if ((ntohl(addr.s_addr) >> 28) != 0xE) return oshibka_nastroek(error, "group is not a multicast address");
            std::memcpy(cfg.group, text, value_len + 1);
        } else if (sravnenie_strok(begin, key_len, "port")) {
            if (!razbor_chisla(value, value_len, 65535, cfg.port) || cfg.port == 0) return oshibka_nastroek(error, "bad port");
        } else if (sravnenie_strok(begin, key_len, "loss_timeout_ms")) {
            if (!razbor_chisla(value, value_len, 60000, cfg.loss_timeout_ms) || cfg.loss_timeout_ms == 0)
                return oshibka_nastroek(error, "bad loss_timeout_ms");
        } else if (sravnenie_strok(begin, key_len, "silence_timeout_s")) {
            if (!razbor_chisla(value, value_len, 3600, cfg.silence_timeout_s) || cfg.silence_timeout_s == 0)
                return oshibka_nastroek(error, "bad silence_timeout_s");
        } else if (sravnenie_strok(begin, key_len, "start_timeout_s")) {
            if (!razbor_chisla(value, value_len, 3600, cfg.start_timeout_s) || cfg.start_timeout_s == 0)
                return oshibka_nastroek(error, "bad start_timeout_s");
        } else if (sravnenie_strok(begin, key_len, "csv")) {
            if (value_len >= sizeof(cfg.csv)) return oshibka_nastroek(error, "csv path is too long");
            std::memcpy(cfg.csv, value, value_len);
            cfg.csv[value_len] = '\0';
        } else {
            return oshibka_nastroek(error, "unknown key");
        }
    }
    out = cfg;  // результат применяется только если весь файл разобран без ошибок
    return true;
}

bool chtenie_nastroek(const char* path, Config& out, const char** error) {
    std::FILE* file = std::fopen(path, "rb");
    if (file == nullptr) return oshibka_nastroek(error, "cannot open config file");
    static char buffer[MAX_CONFIG_SIZE + 1];
    const std::size_t size = std::fread(buffer, 1, sizeof(buffer), file);
    const bool read_error = std::ferror(file) != 0;
    std::fclose(file);
    if (read_error) return oshibka_nastroek(error, "cannot read config file");
    return razbor_nastroek(buffer, size, out, error);
}
