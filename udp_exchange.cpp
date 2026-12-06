#include <arpa/inet.h>
#include <poll.h>
#include <sys/socket.h>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>

// Общее число участников обмена: сервер с ID 0 и клиенты с ID от 1 до NODE_COUNT - 1.
// Для всех компьютеров используется одно и то же значение этой константы.
constexpr int NODE_COUNT = 3;
static_assert(NODE_COUNT >= 2 && NODE_COUNT <= 256, "NODE_COUNT must be 2..256: node ID is sent in one byte");

// Время ожидания сервером недостающих пакетов после последнего принятого пакета.
// После истечения интервала пакеты отмечаются потерянными и начинается новый раунд.
constexpr auto LOSS_TIMEOUT = std::chrono::milliseconds(10);
// При отсутствии пакетов в течение этого времени остальные узлы считаются остановленными.
constexpr auto SILENCE_TIMEOUT = std::chrono::seconds(5);
// Максимальное ожидание первого пакета клиентом после запуска.
constexpr auto START_TIMEOUT = std::chrono::seconds(60);

// Формат пакета: 8 байт номера раунда в сетевом порядке и 1 байт ID отправителя.
constexpr int PACKET_SIZE = 9;

using Clock = std::chrono::steady_clock;

// Функции измерения и записи статистики реализованы в statistics.cpp
std::FILE* open_csv(const char* path, int node_count);
Clock::duration write_round(std::FILE* csv, unsigned long long round, int lost, Clock::time_point origin,
                            const Clock::time_point* events, const bool* has, int node_count);
void write_silent_rounds(std::FILE* csv, unsigned long long first, unsigned long long last, int node_count);
void print_round(unsigned long long round, int lost, Clock::duration exchange);

// Состояние текущего раунда на данном узле.
struct Round {
    unsigned long long number = 0;          // 0 - клиент ещё не получил ни одного пакета
    Clock::time_point start;                // когда узел начал раунд
    Clock::time_point events[NODE_COUNT];   // когда пришёл пакет узла (свой - когда отправлен)
    bool has[NODE_COUNT] = {};              // пришёл ли пакет узла (свой - отправлен ли)
    int received = 0;                       // сколько пакетов других узлов пришло
};

void check(int result, const char* operation) {
    if (result < 0) {
        std::perror(operation);
        std::exit(1);
    }
}

void begin_round(Round& round, unsigned long long number) {
    round = Round{};
    round.number = number;
    round.start = Clock::now();
}

void send_packet(int fd, const sockaddr_in& group, Round& round, unsigned char id) {
    unsigned char packet[PACKET_SIZE];
    for (int i = 0; i < 8; ++i) packet[i] = static_cast<unsigned char>(round.number >> (56 - 8 * i));
    packet[8] = id;
    check(sendto(fd, packet, sizeof(packet), 0,
                 reinterpret_cast<const sockaddr*>(&group), sizeof(group)), "sendto");
    round.events[id] = Clock::now();
    round.has[id] = true;
}

// Сохраняет результат раунда в CSV; сервер печатает все раунды, клиент — только раунды с потерями.
void finish_round(std::FILE* csv, const Round& round, unsigned char id) {
    const int lost = NODE_COUNT - 1 - round.received;
    // На сервере отсчёт начинается перед отправкой, на клиенте — при получении первого пакета раунда.
    Clock::time_point origin = round.start;
    if (id != 0) {
        origin = Clock::time_point::max();
        for (int node = 0; node < NODE_COUNT; ++node) {
            if (round.has[node] && round.events[node] < origin) origin = round.events[node];
        }
    }
    const auto exchange = write_round(csv, round.number, lost, origin, round.events, round.has, NODE_COUNT);
    if (id == 0 || lost > 0) print_round(round.number, lost, exchange);
}

int main(int argc, char** argv) {
    if (argc != 3 && argc != 4) {
        std::fprintf(stderr, "Usage: ./udp_node <server|1..%d> <local-ip> [csv-file]\n", NODE_COUNT - 1);
        return 1;
    }
    unsigned char id = 0;
    if (std::strcmp(argv[1], "server") != 0) {
        char* end = nullptr;
        const long value = std::strtol(argv[1], &end, 10);
        if (end == argv[1] || *end != '\0' || value < 0 || value >= NODE_COUNT) {
            std::fprintf(stderr, "Expected server or a number from 0 to %d\n", NODE_COUNT - 1);
            return 1;
        }
        id = static_cast<unsigned char>(value);
    }
    const int fd = socket(AF_INET, SOCK_DGRAM, 0);
    check(fd, "socket");

    sockaddr_in group{};
    group.sin_family = AF_INET;
    group.sin_port = htons(5000);
    inet_pton(AF_INET, "239.10.0.1", &group.sin_addr);

    ip_mreq membership{};
    membership.imr_multiaddr = group.sin_addr;
    if (inet_pton(AF_INET, argv[2], &membership.imr_interface) != 1) {
        std::fprintf(stderr, "Expected a local IPv4 address\n");
        return 1;
    }
    const int reuse = 1;
    check(setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)), "SO_REUSEADDR");
    check(bind(fd, reinterpret_cast<const sockaddr*>(&group), sizeof(group)), "bind");
    check(setsockopt(fd, IPPROTO_IP, IP_MULTICAST_IF, &membership.imr_interface,
                     sizeof(membership.imr_interface)), "IP_MULTICAST_IF");
    check(setsockopt(fd, IPPROTO_IP, IP_ADD_MEMBERSHIP, &membership, sizeof(membership)), "IP_ADD_MEMBERSHIP");

    // По умолчанию измерения сохраняются в node<ID>.csv; другое имя задаётся третьим аргументом.
    char default_csv[32];
    std::snprintf(default_csv, sizeof(default_csv), "node%u.csv", static_cast<unsigned>(id));
    const char* csv_path = argc == 4 ? argv[3] : default_csv;
    std::FILE* csv = open_csv(csv_path, NODE_COUNT);
    if (csv == nullptr) {
        std::perror(csv_path);
        return 1;
    }
    std::printf("Node %u joined, NODE_COUNT = %d, CSV: %s\n", static_cast<unsigned>(id), NODE_COUNT, csv_path);
    std::fflush(stdout);

    Round cur;  // данные текущего раунда
    const auto started = Clock::now();
    auto last_packet = started;  // момент получения последнего нужного пакета
    if (id == 0) {
        begin_round(cur, 1);
        send_packet(fd, group, cur, id);
    }

    // Обмен выполняется непрерывно до Ctrl+C; потеря отдельных пакетов его не останавливает.
    for (;;) {
        // Раунд завершён, когда свой пакет отправлен и данные остальных узлов получены.
        if (cur.number != 0 && cur.has[id] && cur.received == NODE_COUNT - 1) {
            finish_round(csv, cur, id);
            begin_round(cur, cur.number + 1);
            if (id == 0) send_packet(fd, group, cur, id);
            continue;
        }

        const auto now = Clock::now();
        const auto silence = cur.number == 0 ? START_TIMEOUT : SILENCE_TIMEOUT;
        auto deadline = (cur.number == 0 ? started : last_packet) + silence;
        if (now >= deadline) {
            std::fprintf(stderr, "No packets for %lld s, stopping\n", static_cast<long long>(silence.count()));
            return 1;
        }
        if (id == 0) {
            // По окончании LOSS_TIMEOUT сервер фиксирует потери и переходит к следующему раунду.
            const auto loss_deadline = std::max(cur.start, last_packet) + LOSS_TIMEOUT;
            if (now >= loss_deadline) {
                finish_round(csv, cur, id);
                begin_round(cur, cur.number + 1);
                send_packet(fd, group, cur, id);
                continue;
            }
            deadline = std::min(deadline, loss_deadline);
        }

        const auto ms = std::chrono::ceil<std::chrono::milliseconds>(deadline - now).count();
        pollfd event{fd, POLLIN, 0};
        const int ready = poll(&event, 1, static_cast<int>(ms));
        check(ready, "poll");
        if (ready == 0) continue;  // обработка истёкшего срока выполняется в начале цикла

        unsigned char packet[PACKET_SIZE];
        const int size = recvfrom(fd, packet, sizeof(packet), MSG_TRUNC, nullptr, nullptr);
        check(size, "recvfrom");
        const auto arrived = Clock::now();
        if (size != PACKET_SIZE) continue;
        unsigned long long number = 0;
        for (int i = 0; i < 8; ++i) number = (number << 8) | packet[i];
        const int from = packet[8];
        // Пропускаем собственный multicast-пакет и пакеты с неизвестным ID.
        if (from == id || from >= NODE_COUNT) continue;
        if (cur.number == 0) begin_round(cur, number);  // клиент присоединяется к текущему обмену
        if (number < cur.number) continue;  // запоздавший пакет прошлого раунда уже учтён как потерянный
        if (number > cur.number) {
            if (id == 0) continue;  // сервер всегда задаёт номер нового раунда
            // При переходе к новому раунду недостающие пакеты предыдущего считаются потерянными.
            finish_round(csv, cur, id);
            if (number > cur.number + 1) {
                // На этот компьютер не поступило ни одного пакета за несколько раундов.
                write_silent_rounds(csv, cur.number + 1, number - 1, NODE_COUNT);
                if (number - 1 == cur.number + 1) std::printf("Round %llu: no packets\n", number - 1);
                else std::printf("Rounds %llu-%llu: no packets\n", cur.number + 1, number - 1);
                std::fflush(stdout);
            }
            begin_round(cur, number);
        }
        if (cur.has[from]) continue;  // повторный пакет
        cur.has[from] = true;
        cur.events[from] = arrived;
        ++cur.received;
        last_packet = arrived;
        // Клиент передаёт данные после получения пакета от узла с предыдущим ID.
        if (id != 0 && from == id - 1 && !cur.has[id]) send_packet(fd, group, cur, id);
    }
}
