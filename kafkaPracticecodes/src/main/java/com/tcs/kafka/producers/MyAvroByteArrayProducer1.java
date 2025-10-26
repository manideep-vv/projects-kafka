package com.tcs.kafka.producers;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import pojo.Greeting;

import java.io.IOException;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

//@Slf4j
public class MyAvroByteArrayProducer1 {
    static Logger log= LoggerFactory.getLogger(MyAvroByteArrayProducer1.class);
    public static void main(String[] args) throws ExecutionException, InterruptedException {
        Callback c=(metadata,exception)->{
            if(exception==null){
                log.info("Record successfully inserted in partition --> {} offset --> {}", metadata.partition(),metadata.offset());
                System.out.println("record has been sent successfully to partition "+ metadata.partition()+" offset -->"+metadata.offset());
            }else{
                System.out.println("Exception came ");
                log.error("Exception occurred",exception);
            }
        };
        Properties p=new Properties();
        String topicName="santu";
        p.put(ProducerConfig.CLIENT_ID_CONFIG,"SDP");
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,"localhost:9092");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG,5000);
        p.put(ProducerConfig.RETRIES_CONFIG,0);


        KafkaProducer<String,byte[]> producer=new KafkaProducer<String, byte[]>(p);

        byte[] byteData = getByteData();
        ProducerRecord<String,byte[]> producerRecord=new ProducerRecord<String,byte[]>(topicName, byteData);
        System.out.println("going to send record to topic "+topicName);
        RecordMetadata metadata = producer.send(producerRecord).get();
        System.out.println("record has been sent successfully to partition "+ metadata.partition()+" offset -->"+metadata.offset());

        int seconds=10;
        sleepForSeconds(seconds);
    }

    private static byte[] getByteData() {
        Greeting g=Greeting.newBuilder().setGreeting("santoor kumari").build();
        byte[] byteData = new byte[0];
        try {
            byteData = g.toByteBuffer().array();
        } catch (IOException e) {
            log.error("Exception occurred while converting data into bytes array",e);
            throw new RuntimeException(e);
        }
        return byteData;
    }

    private static void sleepForSeconds(int seconds) {
        try {
            log.info("Thread is going to sleep for {} seconds",seconds);
            Thread.sleep(seconds*1000);
            log.info("thread waken up from sleep after {}",seconds);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }
}
