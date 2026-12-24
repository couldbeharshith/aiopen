$sku = [guid]::NewGuid().ToString("N")
function Invoke-RecoveryStep([string]$Step) {
    @"
import httpx,sys,time
step,sku=sys.argv[1:]
with httpx.Client(base_url="http://gateway/api") as c:
    def stock():
        products=c.get("/stores/recovery/products").raise_for_status().json()["products"]
        return next((p["available"] for p in products if p["product_id"]==sku),None)
    if step!="restart":
        payload=dict(store_id="recovery",product_id=sku,stock=int(step),users=1)
        c.post("/eval/setup",json=payload).raise_for_status()
    if step=="2":
        time.sleep(2)
        assert stock()==1, "Expected stale but available catalog"
    else:
        for _ in range(300):
            if stock()==(1 if step=="1" else 2):
                break
            time.sleep(.2)
        else:
            raise TimeoutError(step)
    print(step, "catalog stock",stock())
"@ | docker compose run --rm -T --no-deps checks python - $Step $sku
    if ($LASTEXITCODE) { throw "Recovery check failed at $Step" }
}
Invoke-RecoveryStep 1
try {
    docker compose kill -s SIGKILL catalog-projector
    if ($LASTEXITCODE) { throw "Kill failed" }
    Invoke-RecoveryStep 2
} finally {
    docker compose start catalog-projector
}
Invoke-RecoveryStep restart
