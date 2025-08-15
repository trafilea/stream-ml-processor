"""
Stream processing with embedded ML
"""
import json
import logging
from typing import Dict, Any, Optional
from datetime import datetime
import numpy as np
import joblib
import boto3
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError
import redis

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class MLStreamProcessor:
    """Process streaming data with ML models"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.model = None
        self.consumer = None
        self.producer = None
        self.redis_client = None
        self.s3_client = boto3.client('s3')
        self.dynamodb = boto3.resource('dynamodb')
        
        self._initialize()
    
    def _initialize(self):
        """Initialize connections and load model"""
        
        # Load ML model
        self._load_model()
        
        # Initialize Kafka consumer
        self.consumer = KafkaConsumer(
            self.config['input_topic'],
            bootstrap_servers=self.config['kafka_brokers'],
            auto_offset_reset='latest',
            enable_auto_commit=True,
            group_id=self.config['consumer_group'],
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        
        # Initialize Kafka producer
        self.producer = KafkaProducer(
            bootstrap_servers=self.config['kafka_brokers'],
            value_serializer=lambda x: json.dumps(x).encode('utf-8'),
            compression_type='gzip'
        )
        
        # Initialize Redis for state management
        self.redis_client = redis.Redis(
            host=self.config['redis_host'],
            port=self.config['redis_port'],
            decode_responses=True
        )
        
        logger.info("Stream processor initialized")
    
    def _load_model(self):
        """Load ML model from S3"""
        
        model_path = self.config['model_path']
        local_path = '/tmp/model.pkl'
        
        # Download from S3
        bucket = model_path.split('/')[2]
        key = '/'.join(model_path.split('/')[3:])
        
        self.s3_client.download_file(bucket, key, local_path)
        self.model = joblib.load(local_path)
        
        logger.info(f"Model loaded from {model_path}")
    
    def process_stream(self):
        """Main stream processing loop"""
        
        logger.info("Starting stream processing...")
        
        for message in self.consumer:
            try:
                # Process message
                result = self._process_message(message.value)
                
                # Send to output topic
                self.producer.send(
                    self.config['output_topic'],
                    value=result,
                    key=message.key
                )
                
                # Update metrics
                self._update_metrics(result)
                
            except Exception as e:
                logger.error(f"Error processing message: {e}")
                self._handle_error(message, e)
    
    def _process_message(self, message: Dict[str, Any]) -> Dict[str, Any]:
        """Process individual message with ML"""
        
        # Extract features
        features = self._extract_features(message)
        
        # Get additional features from state store
        state_features = self._get_state_features(message.get('entity_id'))
        features.update(state_features)
        
        # Make prediction
        prediction = self._predict(features)
        
        # Prepare result
        result = {
            'timestamp': datetime.utcnow().isoformat(),
            'entity_id': message.get('entity_id'),
            'prediction': prediction,
            'features': features,
            'model_version': self.config['model_version']
        }
        
        # Update state
        self._update_state(message.get('entity_id'), result)
        
        return result
    
    def _extract_features(self, message: Dict[str, Any]) -> Dict[str, Any]:
        """Extract features from message"""
        
        features = {}
        
        # Extract configured features
        for feature_name, feature_path in self.config['feature_mapping'].items():
            value = message
            for key in feature_path.split('.'):
                value = value.get(key, 0)
            features[feature_name] = value
        
        # Add computed features
        if 'amount' in message:
            features['log_amount'] = np.log1p(message['amount'])
        
        return features
    
    def _get_state_features(self, entity_id: str) -> Dict[str, Any]:
        """Get features from state store"""
        
        if not entity_id:
            return {}
        
        # Try Redis first
        state_key = f"state:{entity_id}"
        state = self.redis_client.get(state_key)
        
        if state:
            return json.loads(state)
        
        # Fall back to DynamoDB
        table = self.dynamodb.Table(self.config['state_table'])
        try:
            response = table.get_item(Key={'entity_id': entity_id})
            if 'Item' in response:
                return response['Item'].get('features', {})
        except Exception as e:
            logger.error(f"Error getting state: {e}")
        
        return {}
    
    def _predict(self, features: Dict[str, Any]) -> float:
        """Make ML prediction"""
        
        # Convert features to array
        feature_array = np.array([features.get(f, 0) for f in self.config['feature_names']])
        
        # Make prediction
        prediction = self.model.predict([feature_array])[0]
        
        return float(prediction)
    
    def _update_state(self, entity_id: str, result: Dict[str, Any]):
        """Update state store with new result"""
        
        if not entity_id:
            return
        
        # Update Redis
        state_key = f"state:{entity_id}"
        self.redis_client.setex(
            state_key,
            3600,  # 1 hour TTL
            json.dumps(result)
        )
        
        # Update DynamoDB (async)
        table = self.dynamodb.Table(self.config['state_table'])
        table.put_item(
            Item={
                'entity_id': entity_id,
                'last_prediction': result['prediction'],
                'last_updated': result['timestamp'],
                'features': result['features']
            }
        )
    
    def _update_metrics(self, result: Dict[str, Any]):
        """Update processing metrics"""
        
        # Increment counter
        self.redis_client.incr('processed_messages')
        
        # Update prediction distribution
        prediction = result['prediction']
        bucket = int(prediction * 10) / 10  # Round to nearest 0.1
        self.redis_client.hincrby('prediction_distribution', str(bucket), 1)
    
    def _handle_error(self, message: Any, error: Exception):
        """Handle processing errors"""
        
        # Send to error topic
        error_message = {
            'timestamp': datetime.utcnow().isoformat(),
            'message': str(message),
            'error': str(error),
            'processor': self.config['processor_id']
        }
        
        self.producer.send(
            self.config['error_topic'],
            value=error_message
        )
        
        # Log error
        logger.error(f"Error processing message: {error}")

def main():
    """Main entry point"""
    
    import yaml
    
    # Load configuration
    with open('configs/stream_config.yaml', 'r') as f:
        config = yaml.safe_load(f)
    
    # Create and run processor
    processor = MLStreamProcessor(config)
    processor.process_stream()

if __name__ == '__main__':
    main()
