package com.demo.consumer;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.function.Consumer;

@Configuration
public class KafkaConsumeStream {

    @Bean
    public Consumer<RiderLocation> processRiderLocation(){
        return riderLocation -> {
            System.out.println(riderLocation.toString());
        };
    };

    @Bean
    public Consumer<String> processRiderStatus(){
        return status -> {
            System.out.println(status);
        };
    };

}
