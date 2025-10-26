package com.tcs.kafka.producers;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tcs.kafka.constants.ApplicationConstants;
import com.tcs.kafka.dto.Student;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.connect.json.JsonSerializer;

import java.io.IOException;
import java.util.Properties;
import java.util.stream.IntStream;

/**
 * This class is used to send the data to topic without using transaction and with using callbacks
 */
public class MessageSenderSendingObj {

    public static void main(String[] args) {
        Callback callback = (metadata, exception) -> {
            if (exception != null) {
                System.out.println(" exception occurred while sending message " + exception);
            } else {
                System.out.println(" record sent successfully to partition --> " + metadata.partition() + " offset-->" + metadata.offset() + " topic -->" + metadata.topic());
            }
        };

        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        ObjectMapper objectMapper = new ObjectMapper();
        KafkaProducer<String, JsonNode> kp = new KafkaProducer<>(p);
        IntStream.rangeClosed(1, 1).forEach(outer -> {
            IntStream.rangeClosed(1, 1).forEach(e -> {
                String firstName = "santu" + e;
                Student s= new Student(e, firstName,"deep"+2,"Mani"+e+"@gmail.com");
                try {
                    JsonNode jsonNode = objectMapper.readTree(objectMapper.writeValueAsBytes(s));

                    kp.send(new ProducerRecord<>(ApplicationConstants.topicName, firstName, jsonNode), callback);
                    System.out.println("send as -->"+jsonNode);
                } catch (IOException ex) {
                    System.out.println("Exception occurred while parsing");
                    throw new RuntimeException(ex);
                }
            });
            long ms=3000;
            sleepForSomeTime(outer, ms);
        });

        waitForFewSecondsToExecuteCallbacks();
    }

    private static void sleepForSomeTime(int outer, long ms) {
        System.out.println("sent batch  "+ outer +"and will be slept for "+ ms /1000+" seconds");
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    private static void waitForFewSecondsToExecuteCallbacks() {
        try {
            System.out.println("All messages have been sent, just going to wait to execute callbacks");
            Thread.sleep(10000);
            System.out.println("wait time is over, main thread is going to die");
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

}
