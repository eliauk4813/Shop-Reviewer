-- 1.参数列表
--1.1.优惠券id
local voucherId=ARGV[1]
--1.2.用户id
local userId=ARGV[2]
--1.3.订单id
local orderId=ARGV[3]

-- 2.数据key
--2.1.库存key
local stockKey='seckill:stock:' .. voucherId
--2.2.订单key
local orderKey='seckill:order:' .. voucherId
--2.3.待投递订单消息hash
local pendingKey='seckill:order:pending'
--2.4.待投递订单重试zset
local pendingRetryKey='seckill:order:pending:retry'

-- 3.脚本业务
--3.1.判断库存是否充足
local stock = tonumber(redis.call('get', stockKey))
if stock == nil then
    return -1
end

if (stock<= 0) then
    --3.2.库存不足，返回1
    return 1
end
--3.3.判断用户是否下单
if(redis.call('sismember',orderKey,userId)==1) then
    --3.4.存在，说明重复下单，返回2
    return 2
end
-- 3.5.扣库存 incrby stockKey -1
redis.call('incrby',stockKey,-1)
-- 3.6.下单(保存)用户 sadd orderKey userId
redis.call('sadd',orderKey,userId)
-- 3.7.记录待投递订单消息，防止应用在发送MQ前宕机导致消息永久丢失
local message='{"id":' .. orderId .. ',"userId":' .. userId .. ',"voucherId":' .. voucherId .. ',"status":1,"payType":1}'
redis.call('hset',pendingKey,orderId,message)
redis.call('zadd',pendingRetryKey,ARGV[4],orderId)
return 0
