package com.tcs.kafka.serdes;

import com.tcs.kafka.dto.Employee;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;

public class MyJsonSerde {
    static public final class MyJsonInnerSerde extends Serdes.WrapperSerde<Employee> {
        public MyJsonInnerSerde() {
            super(new MyJsonSerializer<>(),new MyJsonDeserializer<>());
        }
    }
    static public Serde<Employee> Integer() {
        return new MyJsonInnerSerde();
    }
}
