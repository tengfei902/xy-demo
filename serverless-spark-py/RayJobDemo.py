#!/usr/bin/env python3
"""
Ray 基础任务演示
展示分布式计算、状态管理和机器学习任务
"""

import ray
import time
import numpy as np
from typing import List, Dict
import logging

# 初始化 Ray
ray.init(
    address='auto',  # 连接到现有集群，或自动启动本地集群
    include_dashboard=True,
    logging_level=logging.INFO
)

print(f"Ray 集群信息: {ray.cluster_resources()}")

@ray.remote
def process_data_chunk(data_chunk: List[float]) -> Dict:
  """处理数据块的远程函数"""
  start_time = time.time()

  # 模拟复杂计算
  processed_data = []
  for value in data_chunk:
    # 模拟一些计算密集型操作
    result = np.sin(value) * np.cos(value) + np.log(abs(value) + 1)
    processed_data.append(result)

  # 模拟 CPU 密集型任务
  time.sleep(0.1)

  processing_time = time.time() - start_time

  return {
    'chunk_size': len(data_chunk),
    'mean_value': np.mean(processed_data),
    'std_value': np.std(processed_data),
    'processing_time': processing_time,
    'worker_id': ray.get_runtime_context().worker_id
  }

@ray.remote
class ModelTrainingActor:
  """模型训练 Actor - 维护状态的分布式组件"""

  def __init__(self, model_id: str):
    self.model_id = model_id
    self.training_data = []
    self.loss_history = []
    self.iterations = 0

  def add_data(self, data_batch: List[float]):
    """添加训练数据"""
    self.training_data.extend(data_batch)
    return f"Model {self.model_id}: Added {len(data_batch)} samples, total: {len(self.training_data)}"

  def train_iteration(self):
    """模拟一次训练迭代"""
    if len(self.training_data) < 10:
      return f"Model {self.model_id}: Not enough data for training"

    # 模拟训练计算
    time.sleep(0.5)
    self.iterations += 1

    # 模拟损失计算
    current_loss = np.random.random() * 0.1 + 0.01 / self.iterations
    self.loss_history.append(current_loss)

    return {
      'model_id': self.model_id,
      'iteration': self.iterations,
      'loss': current_loss,
      'data_size': len(self.training_data),
      'worker_id': ray.get_runtime_context().worker_id
    }

  def get_status(self):
    """获取模型状态"""
    return {
      'model_id': self.model_id,
      'iterations': self.iterations,
      'data_size': len(self.training_data),
      'avg_loss': np.mean(self.loss_history[-10:]) if self.loss_history else 0,
      'worker_id': ray.get_runtime_context().worker_id
    }

def distributed_data_processing():
  """分布式数据处理示例"""
  print("\n=== 分布式数据处理 ===")

  # 生成测试数据
  large_dataset = list(np.random.random(1000) * 100)

  # 将数据分块
  chunk_size = 50
  data_chunks = [
    large_dataset[i:i + chunk_size]
    for i in range(0, len(large_dataset), chunk_size)
  ]

  print(f"将 {len(large_dataset)} 条数据分成 {len(data_chunks)} 个块进行分布式处理")

  # 并行处理所有数据块
  start_time = time.time()

  # 提交所有任务到 Ray 集群
  futures = [process_data_chunk.remote(chunk) for chunk in data_chunks]

  # 等待所有任务完成并收集结果
  results = ray.get(futures)

  total_time = time.time() - start_time

  # 分析结果
  total_processed = sum(result['chunk_size'] for result in results)
  avg_processing_time = np.mean([result['processing_time'] for result in results])
  unique_workers = len(set(result['worker_id'] for result in results))

  print(f"处理完成: {total_processed} 条数据")
  print(f"总时间: {total_time:.2f} 秒")
  print(f"平均每块处理时间: {avg_processing_time:.2f} 秒")
  print(f"使用的 Worker 数量: {unique_workers}")
  print(f"加速比: {sum(result['processing_time'] for result in results) / total_time:.2f}x")

  return results

def actor_based_training():
  """基于 Actor 的分布式训练示例"""
  print("\n=== 基于 Actor 的分布式训练 ===")

  # 创建多个训练 Actor
  model_actors = [
    ModelTrainingActor.remote(f"model_{i}")
    for i in range(3)
  ]

  # 为每个 Actor 分发数据
  training_data = list(np.random.random(200) * 10)

  data_addition_futures = []
  for i, actor in enumerate(model_actors):
    # 为每个模型分配不同的数据子集
    start_idx = i * 50
    end_idx = start_idx + 70  # 故意重叠以展示不同行为
    actor_data = training_data[start_idx:end_idx]

    data_addition_futures.append(
        actor.add_data.remote(actor_data)
    )

  # 等待数据添加完成
  data_results = ray.get(data_addition_futures)
  for result in data_results:
    print(result)

  # 并行训练迭代
  print("\n开始并行训练...")
  training_results = []
  for iteration in range(5):
    print(f"\n训练迭代 {iteration + 1}")

    # 所有 Actor 并行训练
    training_futures = [actor.train_iteration.remote() for actor in model_actors]
    iteration_results = ray.get(training_futures)

    for result in iteration_results:
      if isinstance(result, dict):
        print(f"  {result['model_id']}: 迭代 {result['iteration']}, 损失: {result['loss']:.4f}")
      else:
        print(f"  {result}")

    training_results.extend(iteration_results)
    time.sleep(1)  # 模拟训练间隔

  # 获取最终状态
  status_futures = [actor.get_status.remote() for actor in model_actors]
  final_statuses = ray.get(status_futures)

  print("\n最终模型状态:")
  for status in final_statuses:
    print(f"  {status['model_id']}: {status['iterations']} 次迭代, "
          f"数据量: {status['data_size']}, 平均损失: {status['avg_loss']:.4f}")

  return training_results, final_statuses

def real_time_stream_processing():
  """实时流处理示例"""
  print("\n=== 实时流处理模拟 ===")

  @ray.remote
  class StreamProcessor:
    def __init__(self, processor_id: str):
      self.processor_id = processor_id
      self.processed_count = 0
      self.start_time = time.time()

    def process_record(self, record: Dict) -> Dict:
      """处理单个流记录"""
      # 模拟实时处理
      processing_time = np.random.random() * 0.1
      time.sleep(processing_time)

      self.processed_count += 1

      # 简单的实时分析
      record['processed_by'] = self.processor_id
      record['processing_time'] = processing_time
      record['running_total'] = self.processed_count
      record['throughput'] = self.processed_count / (time.time() - self.start_time)

      return record

  # 创建多个流处理器
  processors = [StreamProcessor.remote(f"stream_proc_{i}") for i in range(3)]

  # 模拟流数据
  print("开始流处理...")
  stream_results = []

  for i in range(30):  # 处理 30 个流记录
    # 轮询分配任务给处理器
    processor = processors[i % len(processors)]

    # 创建模拟数据记录
    stream_record = {
      'record_id': i,
      'timestamp': time.time(),
      'value': np.random.random() * 100,
      'source': f"source_{np.random.randint(1, 4)}"
    }

    # 异步处理（不等待立即返回 future）
    future = processor.process_record.remote(stream_record)
    stream_results.append(future)

    # 模拟数据到达间隔
    time.sleep(0.05)

  # 收集处理结果
  processed_records = ray.get(stream_results)

  # 分析流处理性能
  total_processed = len(processed_records)
  avg_processing_time = np.mean([r['processing_time'] for r in processed_records])
  throughputs = [r['throughput'] for r in processed_records if 'throughput' in r]
  avg_throughput = np.mean(throughputs) if throughputs else 0

  print(f"流处理完成: {total_processed} 条记录")
  print(f"平均处理时间: {avg_processing_time:.3f} 秒")
  print(f"平均吞吐量: {avg_throughput:.1f} 记录/秒")

  # 显示最后几条处理结果
  print("\n最后5条处理结果:")
  for record in processed_records[-5:]:
    print(f"  记录 {record['record_id']}: {record['processed_by']}, "
          f"值: {record['value']:.2f}, 耗时: {record['processing_time']:.3f}s")

  return processed_records

def main():
  """主函数 - 执行所有 Ray 示例"""
  print("🚀 Ray 分布式计算演示")
  print("=" * 50)

  try:
    # 1. 分布式数据处理
    processing_results = distributed_data_processing()

    # 2. Actor 模式训练
    training_results, model_statuses = actor_based_training()

    # 3. 实时流处理
    stream_results = real_time_stream_processing()

    # 显示集群利用率统计
    print("\n" + "=" * 50)
    print("📊 集群利用率统计")
    print("=" * 50)

    cluster_resources = ray.cluster_resources()
    available_resources = ray.available_resources()

    print(f"集群总资源: {cluster_resources}")
    print(f"当前可用资源: {available_resources}")

    # 计算资源利用率
    if 'CPU' in cluster_resources and 'CPU' in available_resources:
      cpu_utilization = (1 - available_resources['CPU'] / cluster_resources['CPU']) * 100
      print(f"CPU 利用率: {cpu_utilization:.1f}%")

    print("\n🎉 所有 Ray 任务执行完成!")

  except Exception as e:
    print(f"❌ 任务执行失败: {e}")
    import traceback
    traceback.print_exc()

  finally:
    # 关闭 Ray
    ray.shutdown()
    print("Ray 已关闭")

if __name__ == "__main__":
  main()