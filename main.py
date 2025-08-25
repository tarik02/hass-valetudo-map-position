import asyncio
import aiomqtt
import zlib
import json
import logging
import os
from dotenv import load_dotenv

logger = logging.getLogger(__name__)

load_dotenv()

DEVICE_NAMESPACE = os.getenv('DEVICE_NAMESPACE', 'valetudo')
DEVICE_NAME = os.getenv('DEVICE_NAME')

MQTT_HOST = os.getenv('MQTT_HOST', 'homeassistant.lan')
MQTT_USERNAME = os.getenv('MQTT_USERNAME')
MQTT_PASSWORD = os.getenv('MQTT_PASSWORD')
MQTT_CLIENT_ID = os.getenv('MQTT_CLIENT_ID')

async def main():
    if DEVICE_NAME is None:
        logger.error("DEVICE_NAME is not set")
        exit(1)

    if DEVICE_NAMESPACE is None:
        logger.error("DEVICE_NAMESPACE is not set")
        exit(1)

    if MQTT_USERNAME is None:
        logger.error("MQTT_USERNAME is not set")
        exit(1)

    if MQTT_PASSWORD is None:
        logger.error("MQTT_PASSWORD is not set")
        exit(1)

    if MQTT_CLIENT_ID is None:
        logger.error("MQTT_CLIENT_ID is not set")
        exit(1)

    mqtt_prefix = f'{DEVICE_NAMESPACE}/{DEVICE_NAME}'

    logger.info('connecting to mqtt')
    async with aiomqtt.Client(MQTT_HOST, username=MQTT_USERNAME, password=MQTT_PASSWORD, identifier=MQTT_CLIENT_ID) as client:
        await client.subscribe([
            (f'{mqtt_prefix}/MapData/map-data', 0),
            (f'homeassistant/vacuum/{DEVICE_NAME}/{DEVICE_NAME}_vacuum/config', 0),
        ])

        logger.info('ready')

        async for message in client.messages:
            logger.debug(f"received MQTT message on topic {message.topic}")

            if message.topic.matches(f'homeassistant/vacuum/{DEVICE_NAME}/{DEVICE_NAME}_vacuum/config'):
                data = json.loads(message.payload)

                await client.publish(
                    f'homeassistant/sensor/{DEVICE_NAME}/{DEVICE_NAME}_sensor_robot_position/config',
                    json.dumps({
                        'availability_topic': data['availability_topic'],
                        'device': data['device'],
                        'icon': 'mdi:flag',
                        'name': 'Robot Position',
                        'object_id': f'valetudo_{DEVICE_NAME.lower()}_robot_position',
                        'unique_id': f'{DEVICE_NAME.lower()}_sensor_robot_position',
                        'state_topic': data['availability_topic'],
                        'payload_available': data['payload_available'],
                        'payload_not_available': data['payload_not_available'],
                        'json_attributes_topic': f'{mqtt_prefix}/MapData/robot-position',
                    }),
                    qos=1,
                    retain=True,
                )

                await client.publish(
                    f'homeassistant/sensor/{DEVICE_NAME}/{DEVICE_NAME}_sensor_charger_location/config',
                    json.dumps({
                        'availability_topic': data['availability_topic'],
                        'device': data['device'],
                        'icon': 'mdi:flag',
                        'name': 'Charger Location',
                        'object_id': f'valetudo_{DEVICE_NAME.lower()}_charger_location',
                        'unique_id': f'{DEVICE_NAME.lower()}_sensor_charger_location',
                        'state_topic': data['availability_topic'],
                        'payload_available': data['payload_available'],
                        'payload_not_available': data['payload_not_available'],
                        'json_attributes_topic': f'{mqtt_prefix}/MapData/charger-location',
                    }),
                    qos=1,
                    retain=True,
                )

                continue

            if message.topic.matches(f'{mqtt_prefix}/MapData/map-data'):
                data = json.loads(zlib.decompress(message.payload).decode('utf-8'))
                for entity in data['entities']:
                    if entity['__class'] == 'PointMapEntity':
                        if entity['type'] == 'robot_position':
                            x, y = entity['points']
                            await client.publish(f'{mqtt_prefix}/MapData/robot-position', json.dumps({'x': x, 'y': y}), qos=1, retain=True)
                        elif entity['type'] == 'charger_location':
                            x, y = entity['points']
                            await client.publish(f'{mqtt_prefix}/MapData/charger-location', json.dumps({'x': x, 'y': y}), qos=1, retain=True)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    asyncio.run(main())
