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

  pyscript_resource = 'tos://tengfei-test/data/LargeDataDemo.py' #pyspark主程序代码地址
  main_args = []
  task = PySparkTask(name='LargeDataDemo',
                     script=pyscript_resource,
                     args=main_args,
                     conf={
                       'serverless.spark.access.key': ak,
                       'serverless.spark.secret.key': sk
                     },
                     queue="cpu_test"
                     )

  job = client.execute(task=task, is_sync=True)

  print('The task executed successfully.')
  print('Tracking ui: %s' % job.get_tracking_url())

if __name__ == "__main__":
  execute_pyspark_task()