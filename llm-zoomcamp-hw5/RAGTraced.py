from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import ConsoleSpanExporter, SimpleSpanProcessor
from sql_exporter import SQLiteSpanExporter

provider = TracerProvider()
# provider.add_span_processor(
#     SimpleSpanProcessor(ConsoleSpanExporter())
# )
provider.add_span_processor(
    SimpleSpanProcessor(SQLiteSpanExporter("same_req_traces.db"))
)
trace.set_tracer_provider(provider)

tracer = trace.get_tracer("llm-zoomcamp")


from rag_helper import RAGBase, INSTRUCTIONS, PROMPT_TEMPLATE

class RagTraced(RAGBase):

    def search(self, query, num_results=5):
        with tracer.start_as_current_span("search"):
            return super().search(query, num_results=num_results)


    def llm(self, prompt):
        with tracer.start_as_current_span("llm"):
            return super().llm(prompt)

    def rag(self, query):
        with tracer.start_as_current_span("rag") as span:
            response = super().rag(query)

            span.set_attribute("input_tokens", response.usage.prompt_tokens)
            span.set_attribute("output_tokens", response.usage.completion_tokens)

            return response.choices[0].message.content