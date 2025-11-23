package com.xy.ss.demo.volcengine.config;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest
public class SystemEnvTest {
  @Autowired
  private SystemEnv systemEnv;

  @Test
  public void testGetAk() {
    System.out.println(systemEnv.getVolcengineAk());
  }

}
