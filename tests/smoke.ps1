$ErrorActionPreference = "Stop"

Write-Host "Creating product..."
$productBody = @{ name = "Phone"; category = "electronics"; price = 500; stock = 100 } | ConvertTo-Json
$product = Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/products" -ContentType "application/json" -Body $productBody

Write-Host "Creating order..."
$orderBody = @{
  customerId = 42
  items = @(
    @{ productId = $product.productId; quantity = 2; price = 500 }
  )
} | ConvertTo-Json -Depth 4
Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/orders" -ContentType "application/json" -Body $orderBody | Out-Null

Write-Host "Waiting for consumer..."
Start-Sleep -Seconds 5

Write-Host "Querying analytics endpoints..."
$prodSales = Invoke-RestMethod -Method Get -Uri "http://localhost:8081/api/analytics/products/$($product.productId)/sales"
$categoryRevenue = Invoke-RestMethod -Method Get -Uri "http://localhost:8081/api/analytics/categories/electronics/revenue"
$customerLtv = Invoke-RestMethod -Method Get -Uri "http://localhost:8081/api/analytics/customers/42/lifetime-value"
$syncStatus = Invoke-RestMethod -Method Get -Uri "http://localhost:8081/api/analytics/sync-status"

Write-Host "Product sales:" ($prodSales | ConvertTo-Json -Compress)
Write-Host "Category revenue:" ($categoryRevenue | ConvertTo-Json -Compress)
Write-Host "Customer LTV:" ($customerLtv | ConvertTo-Json -Compress)
Write-Host "Sync status:" ($syncStatus | ConvertTo-Json -Compress)

if ($prodSales.totalQuantitySold -lt 2) {
  throw "Smoke test failed: totalQuantitySold is unexpected."
}

Write-Host "Smoke test passed."
