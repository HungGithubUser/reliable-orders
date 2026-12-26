import httpx


def save_order_tool(operation_key: str):
    def save_order(ref: str) -> str:
        """Saves an order."""
        res = httpx.post(
            "http://127.0.0.1:5100/orders",
            json={"ref": ref},
            headers={"Idempotency-Key": operation_key},
        )
        return res.json()["result"]

    return save_order
