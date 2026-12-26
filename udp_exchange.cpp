#include <arpa/inet.h>
#include <fcntl.h>
#include <sys/socket.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <unistd.h>

#ifdef ENABLE_CRASH_TEST
#include <sys/mman.h>
#endif

#include "config.h"

// Тайм-ауты (LOSS_TIMEOUT, SILENCE_TIMEOUT, START_TIMEOUT), адрес группы и порт задаются в Config
// (значения по умолчанию - в config.h, переопределяются конфигурационным файлом):
// - loss_timeout_ms: ожидание сервером недостающих пакетов после последнего принятого пакета;
//   после истечения интервала пакеты отмечаются потерянными и начинается новый раунд;
// - silence_timeout_s: при отсутствии пакетов в течение этого времени узлы считаются остановленными;
// - start_timeout_s: максимальное ожидание первого пакета клиентом после запуска.

// Формат пакета: 8 байт номера раунда, 1 байт ID отправителя и 1015 нулевых байт.
constexpr int PACKET_SIZE = 1024;

using Clock = std::chrono::steady_clock;

// Функции измерения и записи статистики реализованы в statistics.cpp
bool otkrytie_csv(const char* path);
bool oshibka_csv();
void zapis_raunda(unsigned long long round, int lost, Clock::time_point origin,
                  const Clock::time_point* events, const bool* has);
void zapis_propuskov(unsigned long long first, unsigned long long last);
void vyvod_raunda(unsigned long long round, int lost);
int zakrytie_csv();
void vyvod_statistiki();

#ifdef ENABLE_CRASH_TEST
static int test_padeniya() {
    // получаем размер страницы памяти
    const long page_size = sysconf(_SC_PAGESIZE);
    if (page_size <= 0) return 1;
    const auto size = static_cast<std::size_t>(page_size);
    // выделяем две страницы памяти
    void* mapping = mmap(nullptr, 2 * size, PROT_READ | PROT_WRITE,
                         MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (mapping == MAP_FAILED) {
        std::perror("mmap");
        return 1;
    }
    auto* bytes = static_cast<unsigned char*>(mapping);
    // запрещаем доступ к второй странице
    if (mprotect(bytes + size, size, PROT_NONE) != 0) {
        std::perror("mprotect");
        munmap(mapping, 2 * size);
        return 1;
    }
    // Запись за границу доступного буфера попадает в защищённую страницу.
    volatile unsigned char* buffer = bytes;
    buffer[size] = 1;
    munmap(mapping, 2 * size);
    return 1;
}
#endif

// Состояние текущего раунда на данном узле.
struct Round {
    unsigned long long number = 0;          // 0 - клиент ещё не получил ни одного пакета
    Clock::time_point start;                // когда узел начал раунд
    Clock::time_point events[NODE_COUNT];   // когда пришёл пакет узла (свой - когда отправлен)
    bool has[NODE_COUNT] = {};              // пришёл ли пакет узла (свой - отправлен ли)
    int received = 0;                       // сколько пакетов других узлов пришло
};

// Ctrl+C и SIGTERM только выставляют флаг: цикл сам закрывает CSV, чтобы данные из буфера попали на диск.
// Сигнал может прийти любому из двух потоков.
static_assert(std::atomic<bool>::is_always_lock_free);
std::atomic<bool> stop_requested{false};
void obrabotka_signala(int) { stop_requested = true; }

void proverka_oshibki(int result, const char* operation) {
    if (result < 0) {
        std::perror(operation);
        std::exit(1);
    }
}
//обнуляет предыдущий, устанавливает новый номер, запоминает время начала раунда.
void nachalo_raunda(Round& round, unsigned long long number) {
    round = Round{};
    round.number = number;
    round.start = Clock::now();
}
// дескриптор сокета, адрес и порт, текущий раунд и номер компа
bool peredacha(int fd, const sockaddr_in& group, Round& round, unsigned char id) {
    unsigned char packet[PACKET_SIZE]{};
    // записываем номер раунда, разиваем номер на 8 отдельный байт и старшим вперед
    for (int i = 0; i < 8; ++i) packet[i] = static_cast<unsigned char>(round.number >> (56 - 8 * i));
    //id отправителя
    packet[8] = id;
    const auto send_deadline = Clock::now() + std::chrono::milliseconds(10);
    while (!stop_requested) {
        //отправляем пакет, через какой сокет, что, сколько, куда, размер адреса
        const auto sent = sendto(fd, packet, sizeof(packet), 0,
                                 reinterpret_cast<const sockaddr*>(&group), sizeof(group));
        if (sent >= 0) {
            round.events[id] = Clock::now();
            round.has[id] = true;
            return true;
        }
        if (errno == EINTR) continue;
        if ((errno == EAGAIN || errno == EWOULDBLOCK) && Clock::now() < send_deadline) continue;
        std::perror("sendto");
        return false;
    }
    return true;
}

// Записывает каждый раунд в CSV; потерянные пакеты выводятся также в терминал.
void zavershenie_raunda(const Round& round, unsigned char id) {
    //кол потерянный пакетов
    const int lost = NODE_COUNT - 1 - round.received;
    // На сервере отсчёт начинается перед отправкой, на клиенте — при получении первого пакета раунда.
    Clock::time_point origin = round.start;
    if (id != 0) {
        origin = Clock::time_point::max();
        for (int node = 0; node < NODE_COUNT; ++node) {
            if (round.has[node] && round.events[node] < origin) origin = round.events[node];
        }
    }
    zapis_raunda(round.number, lost, origin, round.events, round.has);
    if (lost > 0) vyvod_raunda(round.number, lost);
}
// количество аргументов, массив аргументов.
int main(int argc, char** argv) {
#ifdef ENABLE_CRASH_TEST
    if (argc == 2 && std::strcmp(argv[1], "--test-crash") == 0) return test_padeniya();
#endif
    if (argc < 3 || argc > 5) {
        std::fprintf(stderr, "Usage: ./udp_node <server|1..%d> <local-ip> [csv-file] [config-file]\n", NODE_COUNT - 1);
        return 1;
    }
    Config cfg;
    if (argc == 5) {
        const char* error = nullptr;
        if (!chtenie_nastroek(argv[4], cfg, &error)) {
            std::fprintf(stderr, "Config %s: %s\n", argv[4], error);
            return 1;
        }
    }
    const auto loss_timeout = std::chrono::milliseconds(cfg.loss_timeout_ms);
    const auto silence_timeout = std::chrono::seconds(cfg.silence_timeout_s);
    const auto start_timeout = std::chrono::seconds(cfg.start_timeout_s);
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
    //создание сокета.
    const int fd = socket(AF_INET, SOCK_DGRAM, 0); // IPv4, UDP, протокол по умолчанию
    proverka_oshibki(fd, "socket");

    //настройка multicast
    sockaddr_in group{};
    group.sin_family = AF_INET;
    group.sin_port = htons(static_cast<unsigned short>(cfg.port)); //номер порта в сетевой порядок байтов
    inet_pton(AF_INET, cfg.group, &group.sin_addr); // ip-адрес из текста в двоичный формат

    ip_mreq membership{};
    membership.imr_multiaddr = group.sin_addr;
    if (inet_pton(AF_INET, argv[2], &membership.imr_interface) != 1) {
        std::fprintf(stderr, "Expected a local IPv4 address\n");
        return 1;
    }
    const int reuse = 1;
    // настройка сокета
    proverka_oshibki(setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)), "SO_REUSEADDR"); // SO_REUSEADDR-разрешение повторного использования адреса
    // привязка сокета к адресу и порту, чтобы принимать пакеты, адресованные multicast-группе.
    proverka_oshibki(bind(fd, reinterpret_cast<const sockaddr*>(&group), sizeof(group)), "bind");
    proverka_oshibki(setsockopt(fd, IPPROTO_IP, IP_MULTICAST_IF, &membership.imr_interface,
                     sizeof(membership.imr_interface)), "IP_MULTICAST_IF"); // выбор интерфейса отправки
    proverka_oshibki(setsockopt(fd, IPPROTO_IP, IP_ADD_MEMBERSHIP, &membership, sizeof(membership)), "IP_ADD_MEMBERSHIP"); // присоединение к multicast-группе

    // Сокет неблокирующий: узел постоянно опрашивает его, не засыпая, чтобы не терять время на пробуждение.
    const int flags = fcntl(fd, F_GETFL, 0);
    proverka_oshibki(flags, "F_GETFL");
    proverka_oshibki(fcntl(fd, F_SETFL, flags | O_NONBLOCK), "O_NONBLOCK");

    // регистрирует обработчик сигналов
    struct sigaction action{};
    action.sa_handler = obrabotka_signala;
    sigemptyset(&action.sa_mask);
    proverka_oshibki(sigaction(SIGINT, &action, nullptr), "sigaction SIGINT"); // Ctrl+C
    proverka_oshibki(sigaction(SIGTERM, &action, nullptr), "sigaction SIGTERM"); // запрос на завершение

    // По умолчанию измерения сохраняются в node<ID>.csv; другое имя задаётся третьим аргументом
    // (приоритетнее) или параметром csv в конфигурационном файле.
    char default_csv[32];
    std::snprintf(default_csv, sizeof(default_csv), "node%u.csv", static_cast<unsigned>(id));
    const char* csv_path = default_csv;
    if (cfg.csv[0] != '\0') csv_path = cfg.csv;
    if (argc >= 4 && std::strcmp(argv[3], "-") != 0) csv_path = argv[3];
    if (!otkrytie_csv(csv_path)) {
        std::perror(csv_path);
        return 1;
    }
    std::printf("Node %u joined, NODE_COUNT = %d, CSV: %s\n", static_cast<unsigned>(id), NODE_COUNT, csv_path);
    std::fflush(stdout);

    int exit_code = 0; // код завершение, 0-нет ошибок, 1-есть
    // обмен данными 
    Round cur;  // данные текущего раунда
    const auto started = Clock::now(); // время запуска обмена
    auto last_packet = started;  // момент получения последнего нужного пакета
    if (id == 0) {
        nachalo_raunda(cur, 1);
        if (!peredacha(fd, group, cur, id)) exit_code = 1; // формирует отправку и прием пакета
    }

    // Обмен выполняется непрерывно до Ctrl+C; потеря отдельных пакетов его не останавливает.
    while (exit_code == 0 && !oshibka_csv()) {
        // Раунд завершён, когда свой пакет отправлен и данные остальных узлов получены.
        if (cur.number != 0 && cur.has[id] && cur.received == NODE_COUNT - 1) {
            zavershenie_raunda(cur, id);
            if (stop_requested) break;
            nachalo_raunda(cur, cur.number + 1);
            if (id == 0 && !peredacha(fd, group, cur, id)) exit_code = 1;
            continue;
        }

        if (stop_requested) break;
        const auto now = Clock::now(); // сохраняет текущее время
        const auto silence = cur.number == 0 ? start_timeout : silence_timeout; // ожидание первого пакета, макс время ожидания поступления пакета после начала
        const auto deadline = (cur.number == 0 ? started : last_packet) + silence; // крайнее время ождания
        if (now >= deadline) {
            std::fprintf(stderr, "No packets for %lld s, stopping\n", static_cast<long long>(silence.count()));
            exit_code = 1;
            break;
        }
        // проверка потери пакетов на сервере
        if (id == 0) {
            // По окончании LOSS_TIMEOUT=10мс сервер фиксирует потери и переходит к следующему раунду.
            const auto loss_deadline = std::max(cur.start, last_packet) + loss_timeout;
            if (now >= loss_deadline) {
                zavershenie_raunda(cur, id);
                nachalo_raunda(cur, cur.number + 1);
                if (!peredacha(fd, group, cur, id)) exit_code = 1;
                continue;
            }
        }

        unsigned char packet[PACKET_SIZE];
        // прием данных
        // декстриптор сокета, буфер для получения, размер буфера, фактический размер пакета, адрес отправителя.
        const int size = recvfrom(fd, packet, sizeof(packet), MSG_TRUNC, nullptr, nullptr);
        // обработка отсутсвия пакетов
        if (size < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) continue;  // сейчас нет доступных, потребовала ожидание, системный вызов был прерван сигналом
            std::perror("recvfrom");
            exit_code = 1;
            break;
        }
        const auto arrived = Clock::now(); // время получения пакета
        if (size != PACKET_SIZE) continue; // размер полученного 
        unsigned long long number = 0;
        for (int i = 0; i < 8; ++i) number = (number << 8) | packet[i]; // номер раунда и отправителя
        const int from = packet[8]; // ID отправителя
        // Проверка отправителя и номер раунда
        if (from == id || from >= NODE_COUNT) continue;
        if (cur.number == 0) nachalo_raunda(cur, number);  // клиент присоединяется к текущему обмену
        if (number < cur.number) continue;  // запоздавший пакет прошлого раунда уже учтён как потерянный
        if (number > cur.number) {
            if (id == 0) continue;  // сервер всегда задаёт номер нового раунда
            // При переходе к новому раунду недостающие пакеты предыдущего считаются потерянными.
            zavershenie_raunda(cur, id);
            // проверка полностью пропущенных 
            if (number > cur.number + 1) {
                // На этот компьютер не поступило ни одного пакета за несколько раундов.
                zapis_propuskov(cur.number + 1, number - 1);
                if (number - 1 == cur.number + 1) std::printf("Round %llu: no packets\n", number - 1);
                else std::printf("Rounds %llu-%llu: no packets\n", cur.number + 1, number - 1);
                std::fflush(stdout);
            }
            nachalo_raunda(cur, number);
        }
        // сохранение полученной информации 
        if (cur.has[from]) continue;  // повторный пакет
        cur.has[from] = true; // отмечает получение
        cur.events[from] = arrived; // сохраняет время
        ++cur.received;
        last_packet = arrived; // обновляет время последнего принятого пакета
        // когда отправлять пакет, очередность
        if (((id == 1 && from == 0) || (id == 2 && from == 1)) && !cur.has[id]) {
            if (!peredacha(fd, group, cur, id)) exit_code = 1;
        }
    }
    if (zakrytie_csv() != 0) {
        std::perror("CSV write/close");
        exit_code = 1;
    } else {
        std::printf("Stopped, CSV saved\n");
    }
    close(fd);
    vyvod_statistiki();
    return exit_code;
}
