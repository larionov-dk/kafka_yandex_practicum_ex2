import time
import random
import logging
from producer import UserActionProducer
from consumers import SingleMessageConsumer, BatchMessageConsumer
import threading

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)


def wait_for_kafka():
    """Ожидание запуска Kafka"""
    print("⏳ Ожидание полного запуска Kafka кластера...")
    time.sleep(30)
    print("✅ Kafka кластер готов!")


class KafkaApplication:
    def __init__(self, bootstrap_servers: str, topic: str):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic

        print(f"🔧 Инициализация приложения:")
        print(f"   Bootstrap servers: {bootstrap_servers}")
        print(f"   Топик: {topic}")

        # Инициализация компонентов
        self.producer = UserActionProducer(bootstrap_servers, topic)
        self.single_consumer = SingleMessageConsumer(bootstrap_servers, topic, "single-consumer-group")
        self.batch_consumer = BatchMessageConsumer(bootstrap_servers, topic, "batch-consumer-group")

        print("✅ Все компоненты инициализированы")

    def start_producer(self, num_messages: int = 30):
        """Запуск продюсера"""
        actions = ["login", "logout", "purchase", "view_page", "add_to_cart"]

        print(f"📤 Отправка {num_messages} тестовых сообщений...")

        successful = 0
        for i in range(num_messages):
            user_id = f"user_{random.randint(1, 100)}"
            action = random.choice(actions)
            metadata = {"sequence": i, "source": "test_app"}

            try:
                self.producer.send_message(user_id, action, metadata)
                successful += 1
            except Exception as e:
                print(f"❌ Ошибка отправки сообщения {i}: {e}")

            time.sleep(0.2)

        # Даем время на отправку всех сообщений
        time.sleep(3)
        print(f"✅ Отправка завершена: {successful}/{num_messages} успешно")

    def start_consumers(self):
        """Запуск консьюмеров"""
        print("📥 Запуск консьюмеров...")

        single_thread = threading.Thread(
            target=self.single_consumer.start_consuming,
            daemon=True,
            name="SingleMessageConsumer"
        )
        batch_thread = threading.Thread(
            target=self.batch_consumer.start_consuming,
            daemon=True,
            name="BatchMessageConsumer"
        )

        single_thread.start()
        batch_thread.start()

        print("✅ Консьюмеры запущены")
        return single_thread, batch_thread

    def run(self):
        """Основной метод запуска"""
        print("=" * 60)
        print("🚀 ЗАПУСК KAFKA ПРИЛОЖЕНИЯ")
        print("=" * 60)

        # Ожидание Kafka
        wait_for_kafka()

        # Запуск консьюмеров
        single_thread, batch_thread = self.start_consumers()

        # Даем время на инициализацию
        print("⏳ Ожидание инициализации консьюмеров...")
        time.sleep(15)

        # Запуск продюсера
        print("🎯 Запуск продюсера...")
        self.start_producer()

        # Основной цикл
        try:
            print("\n" + "=" * 60)
            print("✅ ПРИЛОЖЕНИЕ РАБОТАЕТ!")
            print("   SingleMessageConsumer - обрабатывает по одному сообщению")
            print("   BatchMessageConsumer  - обрабатывает пачки по 10+ сообщений")
            print("   Kafka UI доступен по: http://localhost:8080")
            print("   Нажмите Ctrl+C для остановки")
            print("=" * 60)

            # Бесконечный цикл
            while True:
                time.sleep(1)

        except KeyboardInterrupt:
            print("\n🛑 Завершение работы...")
        finally:
            self.producer.close()
            print("👋 Приложение остановлено")


if __name__ == "__main__":
    try:
        # Используем все 3 брокера
        BOOTSTRAP_SERVERS = "localhost:19092,localhost:19093,localhost:19094"

        TOPIC = "user-actions"

        app = KafkaApplication(BOOTSTRAP_SERVERS, TOPIC)
        app.run()

    except Exception as e:
        print(f"💥 Критическая ошибка: {e}")
        import traceback

        traceback.print_exc()