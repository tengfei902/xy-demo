package com.xy.ss.demo.volcengine;

import com.google.gson.Gson;
import com.volcengine.emr.serverless.Job;
import com.volcengine.emr.serverless.ServerlessClientOption;
import com.volcengine.emr.serverless.ServerlessQueryClient;

public class SparkSqlDemo {

  public void createClient() {
    String ak = "";
    String sk = "";
    String endpoint = "https://open.volcengineapi.com";
    String service = "emr_serverless";
    String region = "ap-southeast-1";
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
      Job job = client.getJob("402783084");

//    Job job = client.executeSQL(new SQLTask.Builder("select 1").name("test_select_1").sync(true).queue("公共队列").build());
    System.out.println(new Gson().toJson(job));
  }

  public static void main(String[] args) {
    SparkSqlDemo sparkSqlDemo = new SparkSqlDemo();
    sparkSqlDemo.createClient();
  }

}
