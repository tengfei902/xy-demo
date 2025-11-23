package com.xy.ss.demo.volcengine;

import com.google.common.collect.ImmutableList;
import com.google.gson.Gson;
import com.volcengine.emr.serverless.JarTask;
import com.volcengine.emr.serverless.Job;
import com.volcengine.emr.serverless.ServerlessClientOption;
import com.volcengine.emr.serverless.ServerlessQueryClient;
import java.util.List;

public class SparkJarWithGpuDemo {

  public static void main(String[] args) {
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

    String jarResource = "tos://hbywtos/aaaaaaaaa/serverlessspark-demo.jar";
    String mainClass = "com.bytedance.las.ServerlessSparkInsertIntoWithoutParamsTest";
    List<String> mainArgs = ImmutableList.of("ywtestdb_bill.studentaa","ywtestdb_bill.studentaa","-","-","-","-","id,name,age");  // jar任务的主类参数
    String taskName = "spark_jar_gpu_test";  // Jar作业名
    String queueName = "test_gpu_queue";  // 需要使用的队列，可选参数，不填将自动选取
    JarTask jarTask = JarTask.builder(jarResource, mainClass)
        .name(taskName)
        .queue(queueName)
        .mainArgs(mainArgs)
        // 用于传入一些任务参数，eg. spark.sql.shuffle.partitions -> 2000
        .addConf("serverless.spark.access.key", "")
        .addConf("serverless.spark.secret.key","")
        .addConf("spark.executor.resource.gpu.discoveryScript","/opt/emr/current/spark/examples/src/main/scripts/getGpusResources.sh")
        .addConf("spark.executor.resource.gpu.vendor","nvidia.com")
        .addConf("spark.executor.resource.gpu.amount","1")
        .addConf("spark.task.resource.gpu.discoveryScript","/opt/emr/current/spark/examples/src/main/scripts/getGpusResources.sh")
        .addConf("spark.task.resource.gpu.vendor","nvidia.com")
        .addConf("spark.task.resource.gpu.amount","1")
        .addConf("emr.serverless.mgpu.core","30")
        .addConf("emr.serverless.mgpu.memory","4096")
        .sync(true) // 同步执行直至任务完成
        .build();

    // 执行任务
    Job job = client.executeJar(jarTask);

    System.out.println(new Gson().toJson(job));
  }

}
