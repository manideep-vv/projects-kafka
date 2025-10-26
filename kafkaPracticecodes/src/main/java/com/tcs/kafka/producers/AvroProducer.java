package com.tcs.kafka.producers;

import com.fasterxml.jackson.databind.annotation.JsonAppend;
import com.tcs.kafka.constants.ApplicationConstants;
import com.tcs.kafka.dto.Employee;
import io.confluent.kafka.serializers.AbstractKafkaAvroSerDeConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.IntegerSerializer;

import java.util.Properties;
import java.util.stream.IntStream;

public class AvroProducer {
    public static void main(String[] args) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, IntegerSerializer.class);
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        p.put(AbstractKafkaAvroSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG,"http://localhost:8081");
        sendMessages(10, p);

    }

    private static void sendMessages(int i, Properties p) {
        KafkaProducer<Integer, Employee> kp = new KafkaProducer<Integer, Employee>(p);
        Employee e = new Employee(1, "manideep");
        IntStream.rangeClosed(1, i).forEach(ele -> {
            kp.send(new ProducerRecord<>(ApplicationConstants.topicName, i, e));
        });
        System.out.println(i+"Messages have been sent");
    }
}
