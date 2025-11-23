package com.xy.ss.demo.volcengine;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

public class SparkJdbcDemo {

  public static void main(String[] args) throws ClassNotFoundException, SQLException {
    String ak = "";
    String sk = "";

    Class.forName("org.volcano.serverless.spark.jdbc.EMRServerlessSparkDriver");
    Properties properties = new Properties();
    properties.setProperty("user", ak);
    properties.setProperty("password", sk);
    Connection conn = DriverManager.getConnection("jdbc:emr-serverless-spark://serverless-spark-jdbc.emr.cn-beijing.volces.com:10009/;queue_name=nyc_zhiji_kerberos-spark", properties);
    Statement statement = conn.createStatement();
    String sql = "select * from tengfei.cross_account_test";
    ResultSet resultSet = statement.executeQuery(sql);
    while (resultSet.next()) {
      System.out.println(resultSet.getString(1));
    }
  }

}
