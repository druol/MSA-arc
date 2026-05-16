curl -X POST http://localhost:8081/balances/alice/create

curl -X POST http://localhost:8081/balances/alice/credit -d '{"amount": "100"}'

curl -X POST http://localhost:8081/balances/alice/debit -d '{"amount": "30"}'


curl http://localhost:8081/balances/alice

curl http://localhost:8081/balances/alice/history



# Проверить баланс                                                                                                       ─╯
curl http://localhost:8081/balances/alice
# История
curl http://localhost:8081/balances/alice/history
