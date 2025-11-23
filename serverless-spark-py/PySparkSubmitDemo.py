def execute_pyspark_task():
  from serverless.client import ServerlessClient
  from serverless.auth import StaticCredentials
  from serverless.task import PySparkTask

  ak = ''
  sk = ''
  region = 'cn-beijing' #用户需根据实际情况填写
  service = 'emr_serverless'
  endpoint = 'emr-serverless.cn-beijing.volcengineapi.com'

  client = ServerlessClient(credentials=StaticCredentials(ak, sk), service=service, region=region, endpoint=endpoint)

  pyscript_resource = 'tos://demo-bucket/path/to/demo.py' #pyspark主程序代码地址
  main_args = []
  task = PySparkTask(name='spark on gpu test',
                     script=pyscript_resource,
                     args=main_args,
                     conf={
                       'serverless.spark.access.key': ak,
                       'serverless.spark.secret.key': sk,
                       ### driver相关参数
                       'spark.driver.resource.gpu.discoveryScript': '/opt/emr/current/spark/examples/src/main/scripts/getGpusResources.sh',
                       'spark.driver.resource.gpu.vendor': 'nvidia.com', #GPU vendor
                       'spark.driver.resource.gpu.amount': '1', #GPU 卡数量
                       ### executor相关参数
                       'spark.executor.resource.gpu.discoveryScript': '/opt/emr/current/spark/examples/src/main/scripts/getGpusResources.sh',
                       'spark.executor.resource.gpu.vendor': 'nvidia.com', #GPU vendor
                       'spark.executor.resource.gpu.amount': '1', #GPU 卡数量
                       ### task相关参数
                       'spark.task.resource.gpu.discoveryScript': '/opt/emr/current/spark/examples/src/main/scripts/getGpusResources.sh',
                       'spark.task.resource.gpu.vendor': 'nvidia.com',
                       'spark.task.resource.gpu.amount': '0.1'
                     }
                     )

  job = client.execute(task=task, is_sync=True)

  print('The task executed successfully.')
  print('Tracking ui: %s' % job.get_tracking_url())

if __name__ == "__main__":
  execute_pyspark_task()