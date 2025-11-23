package com.xy.ss.demo.volcengine.config;

import lombok.Getter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;

@Configuration
@Getter
public class SystemEnv {

  @Value("${volcengine.ak}")
  private String volcengineAk;

  @Value("${volcengine.sk}")
  private String volcengineSk;

}
