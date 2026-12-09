#pragma once

#include <arpa/inet.h>
#include <charconv>
#include <cstddef>
#include <string>
#include <string_view>

inline constexpr std::size_t MAX_CONFIG_SIZE = 4096;

struct Config {
    in_addr multicast_group{};
    unsigned short port = 0;
};

inline std::string_view trim_config(std::string_view text) {
    constexpr std::string_view whitespace = " \t\r";
    const auto first = text.find_first_not_of(whitespace);
    if (first == std::string_view::npos) return {};
    return text.substr(first, text.find_last_not_of(whitespace) - first + 1);
}

// Оба ключа обязательны; неизвестные и повторяющиеся ключи считаются ошибкой.
inline bool parse_config(std::string_view text, Config& output) {
    if (text.size() > MAX_CONFIG_SIZE || text.find('\0') != std::string_view::npos) {
        return false;
    }
    Config config;
    bool has_group = false;
    while (!text.empty()) {
        const auto newline = text.find('\n');
        const auto line = trim_config(text.substr(0, newline));
        if (newline == std::string_view::npos) text = {};
        else text.remove_prefix(newline + 1);
        if (line.empty() || line.front() == '#') continue;
        const auto equal = line.find('=');
        if (equal == std::string_view::npos) return false;
        const auto key = trim_config(line.substr(0, equal));
        const auto value = trim_config(line.substr(equal + 1));
        if (value.empty()) return false;
        if (key == "multicast_group" && !has_group) {
            const std::string ip(value);
            if (inet_pton(AF_INET, ip.c_str(), &config.multicast_group) != 1 ||
                !IN_MULTICAST(ntohl(config.multicast_group.s_addr))) return false;
            has_group = true;
        } else if (key == "port" && config.port == 0) {
            unsigned int port = 0;
            const auto end = value.data() + value.size();
            const auto result = std::from_chars(value.data(), end, port);
            if (result.ec != std::errc{} || result.ptr != end || port == 0 || port > 65535) {
                return false;
            }
            config.port = static_cast<unsigned short>(port);
        } else return false;
    }
    if (!has_group || config.port == 0) return false;
    output = config;
    return true;
}
