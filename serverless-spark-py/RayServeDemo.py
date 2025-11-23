# text_ml.py
import starlette
from ray import serve
import transformers
from typing import Dict, Any

@serve.deployment
class Translator:
  def __init__(self):
    # 初始化模型等资源
    self.pipeline = None
    self.target_language = None

  def reconfigure(self, config: Dict[str, Any]) -> None:
    # 当user_config更新时，此方法会被自动调用
    self.target_language = config.get("target_language", "french")
    model_name = config.get("model_name", "Helsinki-NLP/opus-mt-en-fr")
    # 可以根据新的配置重新加载模型
    if self.pipeline is None or model_name != getattr(self, '_current_model', None):
      self.pipeline = transformers.pipeline("translation_en_to_fr", model=model_name)
      self._current_model = model_name

  async def __call__(self, request: starlette.requests.Request) -> str:
    # 处理翻译请求
    data = await request.json()
    text = data.get("text", "")
    if self.pipeline is not None:
      result = self.pipeline(text)
      return result[0]['translation_text']
    return "Model not ready."

@serve.deployment
class Summarizer:
  def reconfigure(self, config: Dict[str, Any]) -> None:
    self.max_length = config.get("max_length", 130)
    self.min_length = config.get("min_length", 30)

  async def __call__(self, request: starlette.requests.Request) -> str:
    # 处理摘要请求
    data = await request.json()
    text = data.get("text", "")
    # 这里应是你的摘要逻辑，使用self.max_length等配置
    return f"Summary of your text (max_chars: {self.max_length})"

# 构建应用
app = Translator.bind()
Summarizer.bind()