# Định nghĩa Doanh thu Xác nhận (`confirmed_total_vnd`)

Trong tầng Gold (`gold/account_facts`) và bảng phục vụ (`serving.account_features`), `confirmed_total_vnd` và `confirmed_orders_count` được tính từ `silver/orders` cho các đơn hàng có trạng thái:

```sql
status IN ('confirmed', 'paid')
```

Định nghĩa này nhất quán trên toàn hệ thống: `services/pipeline/app.py` (Gold & Publish), `services/mcp-data/app.py` (`query_gold`), và câu trả lời của `agent-api`.
