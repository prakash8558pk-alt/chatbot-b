from slowapi import Limiter
from slowapi.util import get_remote_address


limiter = Limiter(key_func=get_remote_address, default_limits=[])



def _passthrough_limit(*args, **kwargs):
    def decorator(func):
        return func
    return decorator


limiter.limit = _passthrough_limit
limiter.shared_limit = _passthrough_limit
