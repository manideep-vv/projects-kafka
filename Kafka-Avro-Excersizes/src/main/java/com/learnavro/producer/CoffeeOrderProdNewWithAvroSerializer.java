package com.learnavro.producer;

import com.learnavro.pojo.*;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.KafkaAvroSerializerConfig;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

public class CoffeeOrderProdNewWithAvroSerializer {
    public static String topic= "coffeeAvro";
    public static void main(String[] args) throws ExecutionException, InterruptedException {

        Callback c=(metadata, exception)->{
            if(exception==null){
                System.out.println("record has been sent successfully to partition "+ metadata.partition()+" offset -->"+metadata.offset()+" topic -->"+ metadata.topic());
            }else{
                System.err.println("Exception came ");
            }
        };
        Properties p=new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,"localhost:9092");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        p.put(KafkaAvroSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG,"http://localhost:8081");
        p.put(ProducerConfig.CLIENT_ID_CONFIG,"Maruthi silver palace");


        KafkaProducer<String,CoffeeOrderNew> producer= new KafkaProducer<String, CoffeeOrderNew>(p);
        System.out.println("going to Sent a record ");
        producer.send(new ProducerRecord<>(topic,createCoffeeOrder("new1")),c).get();

        System.out.println("program will be terminated now");

    }

    private static CoffeeOrderNew createCoffeeOrder(String name) {
        OrderLineItem orderLineItem= OrderLineItem.newBuilder()
                .setName("laptop")
                .setQuantity(20)
                .setSize(Size.SMALL)
                .build();
        Address address=Address.newBuilder()
                .setCity("Chicago")
                .setCountry("USA")
                .setAddressLine1("Wells fargo north carolina")
                .setStateProvince("California")
                .setZip("234123")
                .build();

        Store store=Store.newBuilder()
                .setId(2)
                .setAddress(address)
                .build();
        CoffeeOrderNew c= CoffeeOrderNew.newBuilder()
                .setId(20)
                .setName(name)
                .setNickName("Mannu")
                .setStore(store)
                .build();
     return  c;
    }

}
