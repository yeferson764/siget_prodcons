#define _CRT_SECURE_NO_WARNINGS
#include <iostream>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <vector>
#include <string>
#include <chrono>
#include <random>
#include <atomic>

using namespace std::chrono_literals;

// Colores para la consola
#define RESET   "\033[0m"
#define RED     "\033[31m"
#define GREEN   "\033[32m"
#define CYAN    "\033[36m"
#define YELLOW  "\033[33m"
#define MAGENTA "\033[35m"

class Semaphore {
public:
    explicit Semaphore(int count = 0) : count_(count) {}
    void wait() {
        std::unique_lock<std::mutex> lk(m_);
        cv_.wait(lk, [&] { return count_ > 0; });
        --count_;
    }
    void signal() {
        std::lock_guard<std::mutex> lk(m_);
        ++count_;
        cv_.notify_one();
    }
private:
    std::mutex m_;
    std::condition_variable cv_;
    int count_;
};

// Datos simulados que produce un sensor de trafico
struct TrafficData {
    int sensorId;
    int vehicleCount;
    std::chrono::system_clock::time_point timestamp;
};

// Bufer circular sencillo
class BoundedBuffer {
public:
    BoundedBuffer(size_t capacity)
        : capacity_(capacity), buffer_(capacity), head_(0), tail_(0) {
    }

    void push(const TrafficData& d) {
        std::lock_guard<std::mutex> lk(mutex_);
        buffer_[tail_] = d;
        tail_ = (tail_ + 1) % capacity_;
    }

    TrafficData pop() {
        std::lock_guard<std::mutex> lk(mutex_);
        TrafficData tmp = buffer_[head_];
        head_ = (head_ + 1) % capacity_;
        return tmp;
    }

private:
    size_t capacity_;
    std::vector<TrafficData> buffer_;
    size_t head_, tail_;
    std::mutex mutex_;
};

// Variables para la simulacion
const size_t BUFFER_CAPACITY = 5;
BoundedBuffer buffer(BUFFER_CAPACITY);

// semaforo contador para huecos libres
Semaphore emptySlots(BUFFER_CAPACITY);

// semaforo contador para elementos rellenos
Semaphore filledSlots(0);

std::atomic<bool> producers_done(false);
std::atomic<int> totalProduced(0);
std::atomic<int> totalConsumed(0);

std::mt19937 rng((unsigned)std::chrono::high_resolution_clock::now().time_since_epoch().count());
int random_between(int a, int b) { std::uniform_int_distribution<int> dist(a, b); return dist(rng); }

// Productor que simula un sensor de trafico que produce lecturas
void producer(int sensorId, int produceCount) {
    for (int i = 0; i < produceCount; ++i) {
        // Simular tiempo de muestreo variable
        std::this_thread::sleep_for(std::chrono::milliseconds(random_between(100, 700)));

        TrafficData d;
        d.sensorId = sensorId;
        d.vehicleCount = random_between(0, 50);
        d.timestamp = std::chrono::system_clock::now();

        // Esperar a que haya hueco
        emptySlots.wait();

        buffer.push(d);
        ++totalProduced;

        std::time_t t = std::chrono::system_clock::to_time_t(d.timestamp);
        std::cout << GREEN << "[Producer " << sensorId << "] produced count=" << d.vehicleCount
            << " at " << std::ctime(&t) << RESET;

        // Señalamos que hay un elemento lleno
        filledSlots.signal();
    }
}

// Consumidor - modulo de analisis que procesa lecturas y detecta eventos
void consumer(int consumerId) {
    while (true) {
        // Esperar a que haya elementos para consumir
        filledSlots.wait();

        TrafficData item = buffer.pop();
        ++totalConsumed;

        emptySlots.signal();

        bool congestion = (item.vehicleCount > 30);
        std::time_t t = std::chrono::system_clock::to_time_t(item.timestamp);

        std::this_thread::sleep_for(std::chrono::milliseconds(random_between(200, 600)));

        if (congestion) {
            std::cout << RED << "[Consumer " << consumerId << "] processed sensor=" << item.sensorId
                << " count=" << item.vehicleCount << " time=" << std::ctime(&t)
                << "  -> congestion=YES" << RESET << '\n';
        }
        else {
            std::cout << CYAN << "[Consumer " << consumerId << "] processed sensor=" << item.sensorId
                << " count=" << item.vehicleCount << " time=" << std::ctime(&t)
                << "  -> congestion=NO" << RESET << '\n';
        }

        if (producers_done && (totalConsumed >= totalProduced)) {
            break;
        }
    }
}

int main() {
    std::cout << YELLOW << "Simulacion Productor-Consumidor con semaforos \n" << RESET;

    // Configuracion para el ejemplo - 3 sensores "productores" y 2 consumidores "analisis"
    const int producersCount = 3;
    const int consumersCount = 2;
    const int itemsPerProducer = 8;

    // Lanzar consumidores
    std::vector<std::thread> consumers;
    for (int i = 0; i < consumersCount; ++i) {
        consumers.emplace_back(consumer, i + 1);
    }

    // Lanzar productores
    std::vector<std::thread> producers;
    for (int i = 0; i < producersCount; ++i) {
        producers.emplace_back(producer, i + 1, itemsPerProducer);
    }

    // Esperar a que terminen los productores
    for (auto& p : producers) p.join();

    // Indicar que ya no habra mas producciones
    producers_done = true;

    for (auto& c : consumers) c.join();

    std::cout << MAGENTA << "\nTodos los productores y consumidores terminaron.\n" << RESET;
    std::cout << MAGENTA << "Total produced: " << totalProduced << "\n";
    std::cout << "Total consumed: " << totalConsumed << RESET << "\n";

    return 0;
}
