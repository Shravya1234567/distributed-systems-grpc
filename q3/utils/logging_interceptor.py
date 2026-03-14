import grpc
import logging

logging.basicConfig(filename="payment_logs.log", level=logging.INFO, 
                    format="%(asctime)s - %(levelname)s - %(message)s")

class LoggingInterceptor(grpc.ServerInterceptor):
    def intercept_service(self, continuation, handler_call_details):
        method_handler = continuation(handler_call_details)
        if method_handler is None:
            return None

        method_name = handler_call_details.method
        metadata = handler_call_details.invocation_metadata
        logging.info(f"Received request for {method_name} with metadata: {metadata}")

        if method_handler.unary_unary:
            def new_unary_unary(request, context):
                try:
                    response = method_handler.unary_unary(request, context)
                    logging.info(f"Response for {method_name}: {response}")
                    return response
                except Exception as e:
                    logging.error(f"Error in {method_name}: {str(e)}")
                    raise e

            return grpc.unary_unary_rpc_method_handler(
                new_unary_unary,
                request_deserializer=method_handler.request_deserializer,
                response_serializer=method_handler.response_serializer
            )

        return method_handler

def get_logging_interceptor():
    return LoggingInterceptor()
