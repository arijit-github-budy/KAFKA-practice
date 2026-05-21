const { Kafka } = require('kafkajs');

const KAFKA_CONFIG = {
    // client id means logical name of your Kafka client. 
    // Best practice to make seperate from each and others.
    // It will help to logging and debug kakfa client erors
    clientId: 'my-kafka-app', 
    brokers: ['localhost:9093']
};

const kafka = new Kafka(KAFKA_CONFIG);

module.exports = kafka;