package com.learnavro.consumer;

import com.learnavro.pojo.CoffeeOrder;
import com.learnavro.producer.CoffeeOrderProdWithAvroSerializer;
import com.learnavro.producer.CoffeeOrderProdWithByteArraySerialzr;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;

public class CoffeeOrderConsAvroDeserializer {
    public static void main(String[] args) throws IOException {
        Properties p= new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,"localhost:9092");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
        p.put(ConsumerConfig.GROUP_ID_CONFIG,"m5");
        p.put(KafkaAvroDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG,"http://localhost:8081");
        //when we read the record, because of this true it will be parsed to specific type here CoffeeOrder instead of parsing to GenericDatarecord
        p.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG,true);
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,"earliest");



        KafkaConsumer<String,CoffeeOrder> consumer=new KafkaConsumer<String, CoffeeOrder>(p);
        consumer.subscribe(List.of(CoffeeOrderProdWithAvroSerializer.topic));

        System.out.println("about to poll");
        Instant start=Instant.now(); int secondsTowaitForEachPoll=4;
        //Loop for duration of 20 seconds instead of looping for ever
        while(Duration.between(start,Instant.now()).getSeconds() <1000){
            try{

            ConsumerRecords<String,CoffeeOrder> records = consumer.poll(Duration.ofSeconds(secondsTowaitForEachPoll));
            System.out.printf("polling since  %d seconds !!! and got %d records %n ",Duration.between(start,Instant.now()).getSeconds(),
                    records.count());

            for (ConsumerRecord<String,CoffeeOrder> record:records){
                System.out.printf("par-> %d, offset- %d value --> %s  %n",record.partition(),record.offset(),
                        record.value().getName());
            }
            }catch(Exception exception){
                System.err.println("Exception occurred and messages will be re-processed"+exception);
            }
        }
    }
}
