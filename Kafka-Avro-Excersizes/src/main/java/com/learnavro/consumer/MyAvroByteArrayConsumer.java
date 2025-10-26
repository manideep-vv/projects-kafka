package com.learnavro.consumer;

import com.learnavro.pojo.Greeting;
import com.learnavro.producer.MyAvroByteArrayProducer;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;

public class MyAvroByteArrayConsumer {
    public static void main(String[] args) throws IOException {

        Properties p=new Properties();
        p.put(ConsumerConfig.GROUP_ID_CONFIG,"1DSTR2");
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,"localhost:9092");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,"earliest");

        KafkaConsumer<String,byte[]> consumer=new KafkaConsumer<String, byte[]>(p);
        consumer.subscribe(List.of(MyAvroByteArrayProducer.topicName));
        System.out.println("about to poll");
        Instant start=Instant.now();
        //Loop for duration of 20 seconds instead of looping for ever
        while(Duration.between(start,Instant.now()).getSeconds() <20){
            ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofSeconds(4));
            System.out.printf("successfully polled !!! and got %d records %n ",records.count());

            for (ConsumerRecord<String,byte[]> record:records){
                System.out.printf("key --> %s, value --> %s  %n",record.key(), Greeting.fromByteBuffer(ByteBuffer.wrap(record.value())).getGreeting());
            }
        }

    }
}
