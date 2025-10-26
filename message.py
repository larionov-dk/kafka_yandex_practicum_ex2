import json
import uuid
from datetime import datetime
from typing import Any, Dict


class UserActionMessage:
    def __init__(self, user_id: str, action: str, timestamp: datetime = None, metadata: Dict[str, Any] = None):
        self.message_id = str(uuid.uuid4())
        self.user_id = user_id
        self.action = action
        self.timestamp = timestamp or datetime.now()
        self.metadata = metadata or {}

    def to_dict(self) -> Dict[str, Any]:
        return {
            'message_id': self.message_id,
            'user_id': self.user_id,
            'action': self.action,
            'timestamp': self.timestamp.isoformat(),
            'metadata': self.metadata
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'UserActionMessage':
        message = cls(
            user_id=data['user_id'],
            action=data['action'],
            timestamp=datetime.fromisoformat(data['timestamp']),
            metadata=data.get('metadata', {})
        )
        message.message_id = data['message_id']
        return message


class MessageSerializer:
    @staticmethod
    def serialize(message: UserActionMessage) -> bytes:
        try:
            return json.dumps(message.to_dict()).encode('utf-8')
        except Exception as e:
            print(f"Ошибка сериализации: {e}")
            raise

    @staticmethod
    def deserialize(data: bytes) -> UserActionMessage:
        try:
            json_data = json.loads(data.decode('utf-8'))
            return UserActionMessage.from_dict(json_data)
        except Exception as e:
            print(f"Ошибка десериализации: {e}")
            raise