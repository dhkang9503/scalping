class ExchangeError(Exception):
    def __init__(self, status, code, message, *, uncertain=False, trigger_crossed=False):
        super().__init__(f"Bitget HTTP {status}, code {code}: {message}")
        self.status = status
        self.code = code
        self.uncertain = uncertain or status >= 500
        self.trigger_crossed = trigger_crossed
