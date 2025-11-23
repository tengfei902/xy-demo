package com.xy.ss.demo.volcengine;

import com.volcengine.emr.serverless.Job;
import com.volcengine.emr.serverless.SQLTask;
import com.volcengine.emr.serverless.ServerlessClientOption;
import com.volcengine.emr.serverless.ServerlessQueryClient;

public class PrestoSqlDemo {

  public void main(String[] args) {
    String ak = "";
    String sk = "";
    String endpoint = "https://emr-serverless.cn-beijing.volcengineapi.com";
    String service = "emr_serverless";
    String region = "cn-beijing";
    int connTimeoutMs = 30000;
    int socketTimeoutMs = 30000;

    ServerlessClientOption options = ServerlessClientOption.builder(ak, sk)
        .endpoint(endpoint)
        .service(service)
        .region(region)
        .connectionTimeoutMs(connTimeoutMs)
        .socketTimeoutMs(socketTimeoutMs)
        .build();

    ServerlessQueryClient client = new ServerlessQueryClient(options);

    Job job = client.executeSQL(new SQLTask.Builder("select 1").name("test_select_1").sync(true).queue("公共队列").build());
  }

}
