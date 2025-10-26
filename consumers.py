from kafka import KafkaConsumer
from kafka.errors import KafkaError
import logging
from message import UserActionMessage, MessageSerializer


class SingleMessageConsumer:
    def __init__(self, bootstrap_servers: str, topic: str, group_id: str):
        self.topic = topic


        # Для SingleMessageConsumer
        self.consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            auto_commit_interval_ms=1000,
            value_deserializer=MessageSerializer.deserialize,
            session_timeout_ms=30000,
            heartbeat_interval_ms=10000,
            api_version=(2, 5, 0),
            security_protocol='PLAINTEXT'
        )



        self.logger = logging.getLogger(__name__)

    def start_consuming(self) -> None:
        try:
            self.logger.info(f"SingleMessageConsumer запущен для топика {self.topic}")

            for message in self.consumer:
                self._process_message(message.value)

        except Exception as e:
            self.logger.error(f"Ошибка в SingleMessageConsumer: {e}")

    def _process_message(self, user_action: UserActionMessage) -> None:
        try:
            print(f"SingleMessageConsumer получил: {user_action.to_dict()}")
            self.logger.info(f"Обработано сообщение: {user_action.message_id}")

        except Exception as e:
            self.logger.error(f"Ошибка обработки сообщения {user_action.message_id}: {e}")


class BatchMessageConsumer:
    def __init__(self, bootstrap_servers: str, topic: str, group_id: str):
        self.topic = topic

        self.consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            fetch_min_bytes=1024,
            fetch_max_wait_ms=5000,
            max_poll_records=100,
            value_deserializer=MessageSerializer.deserialize,
            session_timeout_ms=30000,
            heartbeat_interval_ms=10000,
            api_version = (2, 5, 0),
            security_protocol = 'PLAINTEXT'
        )

        self.logger = logging.getLogger(__name__)
        self.batch_size = 10

    def start_consuming(self) -> None:
        try:
            self.logger.info(f"BatchMessageConsumer запущен для топика {self.topic}")

            while True:
                message_batch = self.consumer.poll(timeout_ms=5000)

                if message_batch:
                    self._process_batch(message_batch)
                else:
                    self.logger.debug("Нет новых сообщений")

        except Exception as e:
            self.logger.error(f"Ошибка в BatchMessageConsumer: {e}")

    def _process_batch(self, message_batch: dict) -> None:
        total_messages = 0
        processed_messages = []

        try:
            for topic_partition, messages in message_batch.items():
                total_messages += len(messages)

            self.logger.info(f"Получена пачка из {total_messages} сообщений")

            if total_messages >= self.batch_size:
                for topic_partition, messages in message_batch.items():
                    for message in messages:
                        try:
                            print(f"BatchMessageConsumer получил: {message.value.to_dict()}")
                            processed_messages.append(message)
                            self.logger.info(f"Обработано сообщение из пачки: {message.value.message_id}")

                        except Exception as e:
                            self.logger.error(f"Ошибка обработки сообщения в пачке: {e}")

                self.consumer.commit()
                self.logger.info(f"Успешно обработана пачка из {len(processed_messages)} сообщений")

            else:
                self.logger.debug(f"Пачка слишком мала ({total_messages} сообщений), ожидаем больше сообщений")

        except Exception as e:
            self.logger.error(f"Ошибка обработки пачки: {e}")