package com.example.projetopratico2analisadordecredito;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = "app.sqs.consumer.enabled=false")
class ProjetoPratico2AnalisadorDeCreditoApplicationTests {

    @Test
    void contextLoads() {
    }

}
