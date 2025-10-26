from kafka import KafkaProducer
from kafka.errors import KafkaError
import logging
from message import UserActionMessage, MessageSerializer


class UserActionProducer:
    def __init__(self, bootstrap_servers: str, topic: str):
        self.topic = topic

        # Настройка продюсера с гарантией At Least Once
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,

            # acks=all - ждем подтверждения от всех реплик
            # Обеспечивает максимальную надежность доставки
            acks='all',

            # retries - количество повторных попыток отправки при ошибках
            # Обеспечивает устойчивость к временным сбоям
            retries=3,

            # retry_backoff_ms - задержка между повторными попытками
            retry_backoff_ms=1000,

            # max_in_flight_requests_per_connection - ограничивает количество одновременных запросов
            # Значение 1 обеспечивает порядок сообщений при retries
            max_in_flight_requests_per_connection=1,

            # request_timeout_ms - таймаут для запросов к брокеру
            request_timeout_ms=30000,

            # linger_ms - время ожидания перед отправкой батча
            linger_ms=10,

            # batch_size - размер батча в байтах
            batch_size=16384,

            # buffer_memory - общий объем памяти для неотправленных сообщений
            buffer_memory=33554432,

            # УБИРАЕМ key_serializer, так как не используем ключи
            # value_serializer - кастомный сериализатор значений
            value_serializer=MessageSerializer.serialize
        )

        self.logger = logging.getLogger(__name__)

    def send_message(self, user_id: str, action: str, metadata: dict = None) -> None:
        """
        Асинхронная отправка сообщения в Kafka топик

        Args:
            user_id: ID пользователя
            action: Действие пользователя
            metadata: Дополнительные метаданные
        """
        try:
            # Создание сообщения
            message = UserActionMessage(user_id, action, metadata=metadata)

            # Отправка сообщения (асинхронно)
            # key=None - не используем ключ для партиционирования
            future = self.producer.send(
                topic=self.topic,
                value=message  # key не передаем вообще
            )

            # Добавление callback для обработки результата отправки
            future.add_callback(self._on_send_success, message)
            future.add_errback(self._on_send_error, message)

            # Вывод сообщения в консоль
            print(f"Отправлено сообщение: {message.to_dict()}")

        except Exception as e:
            self.logger.error(f"Ошибка при отправке сообщения: {e}")

    def _on_send_success(self, message: UserActionMessage, record_metadata) -> None:
        """Callback при успешной отправке"""
        self.logger.info(
            f"Сообщение успешно доставлено в топик {record_metadata.topic}, "
            f"партиция {record_metadata.partition}, "
            f"оффсет {record_metadata.offset}"
        )

    def _on_send_error(self, message: UserActionMessage, exception: KafkaError) -> None:
        """Callback при ошибке отправки"""
        self.logger.error(f"Ошибка доставки сообщения {message.message_id}: {exception}")

    def close(self) -> None:
        """Закрытие продюсера"""
        self.producer.flush()
        self.producer.close()