# 简介 
*Seata 是一款开源的分布式事务解决方案，致力于提供高性能和简单易用的分布式事务服务。Seata 将为用户提供了 AT、TCC、SAGA 和 XA 事务模式，为用户打造一站式的分布式解决方案。
本案例基于seata1.3.0+AT模式+nacos1.3.2开发（http://seata.io/zh-cn/docs/overview/what-is-seata.html）*
###### 主要功能：
1. 基于seata-TCC模式实现银行转账下分布式系统的分布式事务。
# 前置条件
+ 基础服务
    + 需要用到Nacos作为注册中心。Nacos的服务搭建和使用可以见运维手册或其他参考文档
https://nacos.io/zh-cn/docs/quick-start.html
    + 需要pu-cloud-db作为数据库层。pu-cloud-db的安装和使用可以参照 [pu-cloud-db使用指引](1_1_3_pu_cloud_db使用手册)
    + 需要seata-server提供TC服务支持（维护全局和分支事务的状态，驱动全局事务提交或回滚。）可参考seata-server部署说明http://seata.io/zh-cn/docs/ops/deploy-by-docker.html
+ 本地环境
    + JDK1.8
    + IDEA
    + seata-server1.3.0
    + mybatis-plus3.3.2
    + mysql8

# 快速入手
## 用例
用户银行转账的的业务逻辑。整个业务逻辑由2个微服务提供支持：

出账账户demo-account-one：转出资金的账户。

入账账户demo-account-two：转入资金的账户。

## 架构图
![pu-cloud-transaction-tcc-xj](uploads/f1fed0eb2974506c0bfe5bcb5a8be092/pu-cloud-transaction-tcc-xj.png)

## 业务设计

tcc模式会根据业务拆分为prepare、commit和rollback三个环节对应tcc模式

第一阶段prepare（完成所有业务检查，预留必须的业务资源）和

第二阶段commit/rollback(

commit:真正执行的业务逻辑，不做任何业务检查，只使用 Try 阶段预留的业务资源。因此，只要 Try 操作成功，Confirm 必须能成功。另外，Confirm 操作需满足幂等性，保证一笔分布式事务能且只能成功一次.

rollback:释放 Try 阶段预留的业务资源。同样的，Cancel 操作也需要满足幂等性)

#### 以当前银行转账为例子:

###### 出账账户demo-account-one

###### prepare: 校验账户是否存在、金额是否满足、初始化转账日志


```java
//这里返回为异常 如果不是异常必须在上一层处理为异常 如果正常返回false或其他会出现prepare执行失败 但是全局事件去执行commit逻辑
public boolean prepare(BusinessActionContext actionContext, ReqDTO reqDTO) {
    if(null == actionContext){
        throw new RuntimeException("BusinessActionContext为空");
    }

    System.err.println("tcc-one-prepare-start = " + actionContext.getXid());

    Account account = accountService.selectByUserId(reqDTO.getFromUserId());
    //校验账户是否存在
    if(account == null ){
        throw new RuntimeException("账户不存在");
    }
    //校验金额是否满足
    if (account.getAmount().subtract(reqDTO.getAmount()).compareTo(BigDecimal.ZERO)<0 ) 
    {
        throw new RuntimeException("余额不足");
    }
    //插入转账日志
    TransferLog transferLog = new TransferLog();
    transferLog.setFromUserId(reqDTO.getFromUserId());
    transferLog.setToUserId(reqDTO.getToUserId());
    transferLog.setAmount(reqDTO.getAmount());
    transferLog.setStatus(0);
    transferLog.setXid(actionContext.getXid());
    transferLog.setBranchId(actionContext.getBranchId());
    transferLogService.insert(transferLog);

   System.err.println("tcc-one-prepare-end = " + actionContext.getXid());

   return true;
}
```

###### commit: 校验转账记录是否存在、是否已经执行过commit、校验账户是否存在、金额是否满足、同步更新账户金额和转账记录状态（未增加重试次数判断）

```java
public boolean commit(BusinessActionContext actionContext) {

    if(null == actionContext){
        return false;
    }

    System.err.println("tcc-one-commit-start = " + actionContext.getXid());

    //查询转账日志不能只查询初始化0的记录 如果出现网络问题已执行过commit状态变更为1 会一直失败
    //查询的时候加上for update
    TransferLog transferLog = transferLogService.selectByBranIdAndXid(actionContext.getBranchId(),actionContext.getXid());
    if( transferLog==null ) {
        //return false;
        throw new RuntimeException("转账记录不存在");
    }
    //网络问题出现已经执行完成 避免再次执行（正常在这里不会出现-1的记录）
    if( transferLog.getStatus()==1 || transferLog.getStatus()==-1) {
        return true;
    }

    Account account = accountService.selectByUserId(transferLog.getFromUserId());

    if(account == null ) {
        //return false;
        throw new RuntimeException("账户不存在");
    }

    if (account.getAmount().subtract(transferLog.getAmount()).compareTo(BigDecimal.ZERO)<0 ) {
        //return false;
        throw new RuntimeException("余额不足");
    }
    
    updateLogAndReduceAccount(transferLog,account);

    System.err.println("tcc-one-commit-end = " + actionContext.getXid());

    return true;
}

@Transactional
public void updateLogAndReduceAccount(TransferLog transferLog,Account account){
    accountService.reduce(account, transferLog.getAmount());
    transferLogService.updateStatus(transferLog,1);
}
```

###### rollback: 查询状态为0的转账记录是否存在不存在插入一条转账失败的记录、更新转账记录状态

```java
//控制回滚次数
AtomicInteger rollback = new AtomicInteger(0);

@Override
public boolean rollback(BusinessActionContext actionContext) {
    int d = rollback.incrementAndGet();
    System.err.println("tcc-one-rollback-start = " + actionContext.getXid());

//        逻辑1：校验不通过  返回异常 回滚异常   rollback会一直重试
//        解决：增加重试次数判断 超过就报警
    if(d>=3){
        //报警
        rollback = new AtomicInteger(0);
        return true;
    }
    TransferLog transferLog = transferLogService.selectByBranIdAndXid(actionContext.getBranchId(),actionContext.getXid());
    if( transferLog==null ) {
        TransferLog transferLogNew = new TransferLog();
//            transferLogNew.setFromUserId(reqDTO.getFromUserId());
//            transferLogNew.setToUserId(reqDTO.getToUserId());
        transferLogNew.setAmount(BigDecimal.ZERO);
        transferLogNew.setStatus(-1);
        transferLogNew.setXid(actionContext.getXid());
        transferLogNew.setBranchId(actionContext.getBranchId());
        transferLogService.insert(transferLogNew);
        rollback = new AtomicInteger(0);
        return true;
        //throw new RuntimeException("转账记录不存在");
    }
    if( transferLog.getStatus()==-1 ) {
        rollback = new AtomicInteger(0);
        return true;
    }
    transferLogService.updateStatus(transferLog,-1);

    System.err.println("tcc-one-rollback-end = " + actionContext.getXid());

    rollback = new AtomicInteger(0);
    return true;
}
```

###### 入账账户demo-account-two

###### prepare: 校验账户是否存在、初始化转账日志

```java
//这里返回为异常 如果不是异常必须在上一层处理为异常 如果正常返回false或其他会出现prepare执行失败 但是全局事件去执行commit逻辑
@Override
public boolean prepare(BusinessActionContext actionContext, ReqDTO reqDTO) {
try {
    if (null == actionContext) {
        throw new RuntimeException("BusinessActionContext为空");
    }

    System.err.println("tcc-two-prepare-start = " + actionContext.getXid());


    Account account = accountService.selectByUserId(reqDTO.getToUserId());

    if (account == null) {
        throw new RuntimeException("账户不存在");
    }

    TransferLog transferLog = new TransferLog();
    transferLog.setFromUserId(reqDTO.getFromUserId());
    transferLog.setToUserId(reqDTO.getToUserId());
    transferLog.setAmount(reqDTO.getAmount());
    transferLog.setStatus(0);
    transferLog.setXid(actionContext.getXid());
    transferLog.setBranchId(actionContext.getBranchId());
    transferLogService.insert(transferLog);

    System.err.println("tcc-two-prepare-end = " + actionContext.getXid());


    return true;
} catch (Exception e) {
    throw new RuntimeException(e);
}
```

###### commit: 校验转账记录是否存在、是否已经执行过commit、校验账户是否存在、金额是否满足、同步更新账户金额和转账记录状态（未增加重试次数判断）

```java
@Override
public boolean commit(BusinessActionContext actionContext) {
    if(null == actionContext){
        throw new RuntimeException("BusinessActionContext为空");
    }

    System.err.println("tcc-two-commit-start = " + actionContext.getXid());

    //查询转账日志不能只查询初始化0的记录 如果出现网络问题已执行过commit状态变更为1 会一直失败
    TransferLog transferLog = transferLogService.selectByBranIdAndXid(actionContext.getBranchId(),actionContext.getXid());
    if( transferLog==null ) {
        throw new RuntimeException("转账记录不存在");
    }

    //网络问题出现已经执行完成 避免再次执行（正常在这里不会出现-1的记录）
    if( transferLog.getStatus()==1 || transferLog.getStatus()==-1) {
        return true;
    }

    Account account = accountService.selectByUserId(transferLog.getToUserId());

    if(account == null ) {
        throw new RuntimeException("账户不存在");
    }

    updateLogAndReduceAccount(transferLog,account);

    System.err.println("tcc-two-commit-end = " + actionContext.getXid());

    return true;
}

@Transactional
public void updateLogAndReduceAccount(TransferLog transferLog,Account account){
    accountService.add(account, transferLog.getAmount());
    transferLogService.updateStatus(transferLog,1);
}
```

###### rollback: 查询状态为0的转账记录是否存在不存在插入一条转账失败的记录、更新转账记录状态（未增加重试次数）

```java
@Override
public boolean rollback(BusinessActionContext actionContext) {
    int d = rollback.decrementAndGet();

    System.err.println("tcc-two-rollback-start = " + actionContext.getXid());
    TransferLog transferLog = transferLogService.selectByBranIdAndXid(actionContext.getBranchId(), actionContext.getXid());
    if (transferLog == null) {
        TransferLog transferLogNew = new TransferLog();
//            transferLogNew.setFromUserId(reqDTO.getFromUserId());
//            transferLogNew.setToUserId(reqDTO.getToUserId());
        transferLogNew.setAmount(BigDecimal.ZERO);
        transferLogNew.setStatus(-1);
        transferLogNew.setXid(actionContext.getXid());
        transferLogNew.setBranchId(actionContext.getBranchId());
        transferLogService.insert(transferLogNew);
        return true;
    }
    if (transferLog.getStatus() == -1) {
        return true;
    }
    transferLogService.updateStatus(transferLog, -1);

    System.err.println("tcc-two-rollback-end = " + actionContext.getXid());

    return true;
}
```
## 异常情况分析

#### 情况1：账户1 prepare校验失败（账户1回滚异常的情况一般都是网络问题，会一直重试或者增加重试次数校验达到次数报警、或者到达重试次数不处理也可以 这个根据具体业务判断抉择）

结果：账户1和账户2未初始化转账记录 账户1执行回滚查询转账记录为空直接插入一条状态为失败-1状态的转账记录、账户2还没有执行prepare 所以也不会执行rollback

```java
2021-01-29 15:57:09.604  INFO 27904 --- [nio-8080-exec-2] io.seata.tm.TransactionManagerHolder     : TransactionManager Singleton io.seata.tm.DefaultTransactionManager@6b273f9b
2021-01-29 15:57:09.612  INFO 27904 --- [nio-8080-exec-2] i.seata.tm.api.DefaultGlobalTransaction  : Begin new global transaction [10.207.12.21:8091:96727830343200768]
tcc-one-prepare-start = 10.207.12.21:8091:96727830343200768
2021-01-29 15:57:09.903  INFO 27904 --- [h_RMROLE_1_1_24] i.s.c.r.p.c.RmBranchRollbackProcessor    : rm handle branch rollback process:xid=10.207.12.21:8091:96727830343200768,branchId=96727830708105216,branchType=TCC,resourceId=TccServiceOne,applicationData={"actionContext":{"action-start-time":1611907029616,"sys::prepare":"prepare","sys::rollback":"rollback","sys::commit":"commit","host-name":"192.168.56.1","reqDTO":{"amount":50,"fromUserId":"wuchp","toUserId":"xiaomin"},"actionName":"TccServiceOne"}}
2021-01-29 15:57:09.904  INFO 27904 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractRMHandler            : Branch Rollbacking: 10.207.12.21:8091:96727830343200768 96727830708105216 TccServiceOne
2021-01-29 15:57:09.921  INFO 27904 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractResourceManager      : TCC resource rollback result : true, xid: 10.207.12.21:8091:96727830343200768, branchId: 96727830708105216, resourceId: TccServiceOne
2021-01-29 15:57:09.922  INFO 27904 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractRMHandler            : Branch Rollbacked result: PhaseTwo_Rollbacked
tcc-one-rollback-start = 10.207.12.21:8091:96727830343200768
2021-01-29 15:57:09.925  INFO 27904 --- [nio-8080-exec-2] i.seata.tm.api.DefaultGlobalTransaction  : [10.207.12.21:8091:96727830343200768] rollback status: Rollbacked
2021-01-29 15:57:09.933 ERROR 27904 --- [nio-8080-exec-2] o.a.c.c.C.[.[.[/].[dispatcherServlet]    : Servlet.service() for servlet [dispatcherServlet] in context with path [] threw exception [Request processing failed; nested exception is java.lang.RuntimeException: 账户不存在] with root cause

java.lang.RuntimeException: 账户不存在
	at com.forms.pds.service.impl.TccServiceOne.prepare(TccServiceOne.java:41) ~[classes/:na]
```
![1611907213_1_](uploads/359ffffb6655596d27a8f533f212a07b/1611907213_1_.png)

```java
{
    "timestamp": "2021-01-29T07:57:09.941+0000",
    "status": 500,
    "error": "Internal Server Error",
    "message": "账户不存在",
    "path": "/tm/purchase"
}
```

#### 情况2：账户1 prepare保存转账日志失败（账户1回滚异常的情况一般都是网络问题，会一直重试或者增加重试次数校验达到次数报警、或者到达重试次数不处理也可以 这个根据具体业务判断抉择）

结果：账户1和账户2未初始化转账记录 账户1执行回滚查询转账记录为空直接插入一条状态为失败-1状态的转账记录、账户2还没有执行prepare 所以也不会执行rollback

```java
2021-01-29 16:03:03.153  INFO 25588 --- [nio-8080-exec-2] io.seata.tm.TransactionManagerHolder     : TransactionManager Singleton io.seata.tm.DefaultTransactionManager@44766b0a
2021-01-29 16:03:03.160  INFO 25588 --- [nio-8080-exec-2] i.seata.tm.api.DefaultGlobalTransaction  : Begin new global transaction [10.207.12.21:8091:96729436807770112]
tcc-one-prepare-start = 10.207.12.21:8091:96729436807770112
2021-01-29 16:03:03.511  INFO 25588 --- [h_RMROLE_1_1_24] i.s.c.r.p.c.RmBranchRollbackProcessor    : rm handle branch rollback process:xid=10.207.12.21:8091:96729436807770112,branchId=96729437223006208,branchType=TCC,resourceId=TccServiceOne,applicationData={"actionContext":{"action-start-time":1611907383163,"sys::prepare":"prepare","sys::rollback":"rollback","sys::commit":"commit","host-name":"192.168.56.1","reqDTO":{"amount":50,"fromUserId":"wuchp","toUserId":"xiaomin"},"actionName":"TccServiceOne"}}
2021-01-29 16:03:03.511  INFO 25588 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractRMHandler            : Branch Rollbacking: 10.207.12.21:8091:96729436807770112 96729437223006208 TccServiceOne
tcc-one-rollback-start = 10.207.12.21:8091:96729436807770112
2021-01-29 16:03:03.593  INFO 25588 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractResourceManager      : TCC resource rollback result : true, xid: 10.207.12.21:8091:96729436807770112, branchId: 96729437223006208, resourceId: TccServiceOne
2021-01-29 16:03:03.594  INFO 25588 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractRMHandler            : Branch Rollbacked result: PhaseTwo_Rollbacked
2021-01-29 16:03:03.597  INFO 25588 --- [nio-8080-exec-2] i.seata.tm.api.DefaultGlobalTransaction  : [10.207.12.21:8091:96729436807770112] rollback status: Rollbacked
2021-01-29 16:03:03.606 ERROR 25588 --- [nio-8080-exec-2] o.a.c.c.C.[.[.[/].[dispatcherServlet]    : Servlet.service() for servlet [dispatcherServlet] in context with path [] threw exception [Request processing failed; nested exception is org.springframework.dao.DataIntegrityViolationException: 
### Error updating database.  Cause: java.sql.SQLException: Field 'amount' doesn't have a default value
### The error may exist in com/forms/pds/dao/TransferLogDao.java (best guess)
### The error may involve com.forms.pds.dao.TransferLogDao.insert-Inline
### The error occurred while setting parameters
### SQL: INSERT INTO transfer_log  ( id, from_user_id, to_user_id,  branch_id, xid, status )  VALUES  ( ?, ?, ?,  ?, ?, ? )
### Cause: java.sql.SQLException: Field 'amount' doesn't have a default value
; Field 'amount' doesn't have a default value; nested exception is java.sql.SQLException: Field 'amount' doesn't have a default value] with root cause

java.sql.SQLException: Field 'amount' doesn't have a default value
```

![1611907213_1_](uploads/359ffffb6655596d27a8f533f212a07b/1611907213_1_.png)

```java
{
    "timestamp": "2021-01-29T08:03:03.612+0000",
    "status": 500,
    "error": "Internal Server Error",
    "message": "\r\n### Error updating database.  Cause: java.sql.SQLException: Field 'amount' doesn't have a default value\r\n### The error may exist in com/forms/pds/dao/TransferLogDao.java (best guess)\r\n### The error may involve com.forms.pds.dao.TransferLogDao.insert-Inline\r\n### The error occurred while setting parameters\r\n### SQL: INSERT INTO transfer_log  ( id, from_user_id, to_user_id,  branch_id, xid, status )  VALUES  ( ?, ?, ?,  ?, ?, ? )\r\n### Cause: java.sql.SQLException: Field 'amount' doesn't have a default value\n; Field 'amount' doesn't have a default value; nested exception is java.sql.SQLException: Field 'amount' doesn't have a default value",
    "path": "/tm/purchase"
}
```

#### 情况3：账户1 prepare成功  账户2 prepare 校验失败

结果：账户1初始化转账记录账户2未初始化转账记录 账户1执行回滚把状态为0的更新为-1失败状态、账户2执行回滚查询转账记录为空直接插入一条状态为失败-1状态的转账记录

账户1回滚失败分析：回滚异常的情况一般都是网络问题，会一直重试或者增加重试次数校验达到次数报警、或者到达重试次数不处理也可以 这个根据具体业务判断抉择

账户2回滚失败分析：回滚异常的情况一般都是网络问题，会一直重试或者增加重试次数校验达到次数报警、或者到达重试次数不处理也可以 这个根据具体业务判断抉择

##### 账户1
```java
2021-01-29 16:08:28.647  INFO 26416 --- [nio-8080-exec-2] io.seata.tm.TransactionManagerHolder     : TransactionManager Singleton io.seata.tm.DefaultTransactionManager@35a94d09
2021-01-29 16:08:28.654  INFO 26416 --- [nio-8080-exec-2] i.seata.tm.api.DefaultGlobalTransaction  : Begin new global transaction [10.207.12.21:8091:96730915794857984]
tcc-one-prepare-start = 10.207.12.21:8091:96730915794857984
tcc-one-prepare-end = 10.207.12.21:8091:96730915794857984
2021-01-29 16:08:28.956  WARN 26416 --- [nio-8080-exec-2] c.f.p.t.b.interceptor.FeignInterceptor   : feign xid：10.207.12.21:8091:96730915794857984
2021-01-29 16:08:29.500  INFO 26416 --- [h_RMROLE_1_1_24] i.s.c.r.p.c.RmBranchRollbackProcessor    : rm handle branch rollback process:xid=10.207.12.21:8091:96730915794857984,branchId=96730916105236480,branchType=TCC,resourceId=TccServiceOne,applicationData={"actionContext":{"action-start-time":1611907708658,"sys::prepare":"prepare","sys::rollback":"rollback","sys::commit":"commit","host-name":"192.168.56.1","reqDTO":{"amount":50,"fromUserId":"wuchp","toUserId":"xiaomin"},"actionName":"TccServiceOne"}}
2021-01-29 16:08:29.500  INFO 26416 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractRMHandler            : Branch Rollbacking: 10.207.12.21:8091:96730915794857984 96730916105236480 TccServiceOne
2021-01-29 16:08:29.515  INFO 26416 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractResourceManager      : TCC resource rollback result : true, xid: 10.207.12.21:8091:96730915794857984, branchId: 96730916105236480, resourceId: TccServiceOne
2021-01-29 16:08:29.516  INFO 26416 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractRMHandler            : Branch Rollbacked result: PhaseTwo_Rollbacked
2021-01-29 16:08:29.518  INFO 26416 --- [nio-8080-exec-2] i.seata.tm.api.DefaultGlobalTransaction  : [10.207.12.21:8091:96730915794857984] rollback status: Rollbacked
tcc-one-rollback-start = 10.207.12.21:8091:96730915794857984
tcc-one-rollback-end = 10.207.12.21:8091:96730915794857984
2021-01-29 16:08:29.526 ERROR 26416 --- [nio-8080-exec-2] o.a.c.c.C.[.[.[/].[dispatcherServlet]    : Servlet.service() for servlet [dispatcherServlet] in context with path [] threw exception [Request processing failed; nested exception is feign.FeignException$InternalServerError: [500] during [POST] to [http://seata-tcc-rm-two/rmTwoApi/prepare] [RmTwoApi#prepare(ReqDTO)]: [{"timestamp":"2021-01-29T08:08:29.446+0000","status":500,"error":"Internal Server Error","message":"java.lang.RuntimeException: 账户不存在","path":"/rmTwoApi/prepare"}]] with root cause

feign.FeignException$InternalServerError: [500] during [POST] to [http://seata-tcc-rm-two/rmTwoApi/prepare] [RmTwoApi#prepare(ReqDTO)]: [{"timestamp":"2021-01-29T08:08:29.446+0000","status":500,"error":"Internal Server Error","message":"java.lang.RuntimeException: 账户不存在","path":"/rmTwoApi/prepare"}]
	at feign.FeignException.serverErrorStatus(FeignException.java:231) ~[feign-core-10.7.4.jar:na]
	at feign.FeignException.errorStatus(FeignException.java:180) ~[feign-core-10.7.4.jar:na]
```

##### 账户2
```java
2021-01-29 16:08:29.140  INFO 20372 --- [nio-8081-exec-1] o.s.web.servlet.DispatcherServlet        : Completed initialization in 6 ms
tcc-two-prepare-start = 10.207.12.21:8091:96730915794857984
2021-01-29 16:08:29.439 ERROR 20372 --- [nio-8081-exec-1] o.a.c.c.C.[.[.[/].[dispatcherServlet]    : Servlet.service() for servlet [dispatcherServlet] in context with path [] threw exception [Request processing failed; nested exception is java.lang.RuntimeException: java.lang.RuntimeException: 账户不存在] with root cause

java.lang.RuntimeException: 账户不存在
	at com.forms.pds.service.impl.TccServiceTwo.prepare(TccServiceTwo.java:38) ~[classes/:na]
	at com.forms.pds.service.impl.TccServiceTwo$$FastClassBySpringCGLIB$$31787ef1.invoke(<generated>) ~[classes/:na]
	at org.springframework.cglib.proxy.MethodProxy.invoke(MethodProxy.java:218) ~[spring-core-5.2.4.RELEASE.jar:5.2.4.RELEASE]

2021-01-29 16:08:29.472  INFO 20372 --- [h_RMROLE_1_1_24] i.s.c.r.p.c.RmBranchRollbackProcessor    : rm handle branch rollback process:xid=10.207.12.21:8091:96730915794857984,branchId=96730918508572672,branchType=TCC,resourceId=TccServiceTwo,applicationData={"actionContext":{"action-start-time":1611907709189,"sys::prepare":"prepare","sys::rollback":"rollback","sys::commit":"commit","host-name":"192.168.56.1","reqDTO":{"amount":50,"fromUserId":"wuchp","toUserId":"xiaomin"},"actionName":"TccServiceTwo"}}
2021-01-29 16:08:29.473  INFO 20372 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractRMHandler            : Branch Rollbacking: 10.207.12.21:8091:96730915794857984 96730918508572672 TccServiceTwo
tcc-two-rollback-start = 10.207.12.21:8091:96730915794857984
2021-01-29 16:08:29.493  INFO 20372 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractResourceManager      : TCC resource rollback result : true, xid: 10.207.12.21:8091:96730915794857984, branchId: 96730918508572672, resourceId: TccServiceTwo
2021-01-29 16:08:29.494  INFO 20372 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractRMHandler            : Branch Rollbacked result: PhaseTwo_Rollbacked

```

![1611908664_1_](uploads/285f6e70c5ceebf26d336b247e69bd5e/1611908664_1_.jpg)

```java
{
    "timestamp": "2021-01-29T08:08:29.533+0000",
    "status": 500,
    "error": "Internal Server Error",
    "message": "[500] during [POST] to [http://seata-tcc-rm-two/rmTwoApi/prepare] [RmTwoApi#prepare(ReqDTO)]: [{\"timestamp\":\"2021-01-29T08:08:29.446+0000\",\"status\":500,\"error\":\"Internal Server Error\",\"message\":\"java.lang.RuntimeException: 账户不存在\",\"path\":\"/rmTwoApi/prepare\"}]",
    "path": "/tm/purchase"
}
```

#### 情况4：账户1 prepare成功  账户2 prepare 保存转账日志失败

结果：账户1初始化转账记录账户2未初始化转账记录 账户1执行回滚把状态为0的更新为-1失败状态、账户2执行回滚查询转账记录为空直接插入一条状态为失败-1状态的转账记录

账户1回滚失败分析：回滚异常的情况一般都是网络问题，会一直重试或者增加重试次数校验达到次数报警、或者到达重试次数不处理也可以 这个根据具体业务判断抉择

账户2回滚失败分析：回滚异常的情况一般都是网络问题，会一直重试或者增加重试次数校验达到次数报警、或者到达重试次数不处理也可以 这个根据具体业务判断抉择

##### 账户1
```java
2021-01-29 16:33:34.406  INFO 26416 --- [nio-8080-exec-4] i.seata.tm.api.DefaultGlobalTransaction  : Begin new global transaction [10.207.12.21:8091:96737757669371904]
tcc-one-prepare-start = 10.207.12.21:8091:96737757669371904
tcc-one-prepare-end = 10.207.12.21:8091:96737757669371904
2021-01-29 16:33:34.488  WARN 26416 --- [nio-8080-exec-4] c.f.p.t.b.interceptor.FeignInterceptor   : feign xid：10.207.12.21:8091:96737757669371904
2021-01-29 16:33:35.017  INFO 26416 --- [h_RMROLE_1_2_24] i.s.c.r.p.c.RmBranchRollbackProcessor    : rm handle branch rollback process:xid=10.207.12.21:8091:96737757669371904,branchId=96737757686149120,branchType=TCC,resourceId=TccServiceOne,applicationData={"actionContext":{"action-start-time":1611909214407,"sys::prepare":"prepare","sys::rollback":"rollback","sys::commit":"commit","host-name":"192.168.56.1","reqDTO":{"amount":50,"fromUserId":"wuchp","toUserId":"xiaomin"},"actionName":"TccServiceOne"}}
2021-01-29 16:33:35.017  INFO 26416 --- [h_RMROLE_1_2_24] io.seata.rm.AbstractRMHandler            : Branch Rollbacking: 10.207.12.21:8091:96737757669371904 96737757686149120 TccServiceOne
2021-01-29 16:33:35.025  INFO 26416 --- [h_RMROLE_1_2_24] io.seata.rm.AbstractResourceManager      : TCC resource rollback result : true, xid: 10.207.12.21:8091:96737757669371904, branchId: 96737757686149120, resourceId: TccServiceOne
2021-01-29 16:33:35.025  INFO 26416 --- [h_RMROLE_1_2_24] io.seata.rm.AbstractRMHandler            : Branch Rollbacked result: PhaseTwo_Rollbacked
2021-01-29 16:33:35.026  INFO 26416 --- [nio-8080-exec-4] i.seata.tm.api.DefaultGlobalTransaction  : [10.207.12.21:8091:96737757669371904] rollback status: Rollbacked
2021-01-29 16:33:35.027 ERROR 26416 --- [nio-8080-exec-4] o.a.c.c.C.[.[.[/].[dispatcherServlet]    : Servlet.service() for servlet [dispatcherServlet] in context with path [] threw exception [Request processing failed; nested exception is feign.FeignException$InternalServerError: [500] during [POST] to [http://seata-tcc-rm-two/rmTwoApi/prepare] [RmTwoApi#prepare(ReqDTO)]: [{"timestamp":"2021-01-29T08:33:34.984+0000","status":500,"error":"Internal Server Error","message":"org.springframework.dao.DataIntegrityViolationException: \r\n### Error updating database.  Cause: ja... (844 bytes)]] with root cause

feign.FeignException$InternalServerError: [500] during [POST] to [http://seata-tcc-rm-two/rmTwoApi/prepare] [RmTwoApi#prepare(ReqDTO)]: [{"timestamp":"2021-01-29T08:33:34.984+0000","status":500,"error":"Internal Server Error","message":"org.springframework.dao.DataIntegrityViolationException: \r\n### Error updating database.  Cause: ja... (844 bytes)]
	at feign.FeignException.serverErrorStatus(FeignException.java:231) ~[feign-core-10.7.4.jar:na]
	at feign.FeignException.errorStatus(FeignException.java:180) ~[feign-core-10.7.4.jar:na]
tcc-one-rollback-start = 10.207.12.21:8091:96737757669371904
tcc-one-rollback-end = 10.207.12.21:8091:96737757669371904

```

##### 账户2
```java
tcc-two-prepare-start = 10.207.12.21:8091:96737757669371904
2021-01-29 16:33:34.978 ERROR 11336 --- [nio-8081-exec-1] o.a.c.c.C.[.[.[/].[dispatcherServlet]    : Servlet.service() for servlet [dispatcherServlet] in context with path [] threw exception [Request processing failed; nested exception is java.lang.RuntimeException: org.springframework.dao.DataIntegrityViolationException: 
### Error updating database.  Cause: java.sql.SQLException: Field 'amount' doesn't have a default value
### The error may exist in com/forms/pds/dao/TransferLogDao.java (best guess)
### The error may involve com.forms.pds.dao.TransferLogDao.insert-Inline
### The error occurred while setting parameters
### SQL: INSERT INTO transfer_log  ( id, from_user_id, to_user_id,  branch_id, xid, status )  VALUES  ( ?, ?, ?,  ?, ?, ? )
### Cause: java.sql.SQLException: Field 'amount' doesn't have a default value
; Field 'amount' doesn't have a default value; nested exception is java.sql.SQLException: Field 'amount' doesn't have a default value] with root cause

java.sql.SQLException: Field 'amount' doesn't have a default value
	at com.mysql.cj.jdbc.exceptions.SQLError.createSQLException(SQLError.java:129) ~[mysql-connector-java-8.0.15.jar:8.0.15]

2021-01-29 16:33:35.001  INFO 11336 --- [h_RMROLE_1_1_24] i.s.c.r.p.c.RmBranchRollbackProcessor    : rm handle branch rollback process:xid=10.207.12.21:8091:96737757669371904,branchId=96737759238041600,branchType=TCC,resourceId=TccServiceTwo,applicationData={"actionContext":{"action-start-time":1611909214691,"sys::prepare":"prepare","sys::rollback":"rollback","sys::commit":"commit","host-name":"192.168.56.1","reqDTO":{"amount":50,"fromUserId":"wuchp","toUserId":"xiaomin"},"actionName":"TccServiceTwo"}}
2021-01-29 16:33:35.002  INFO 11336 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractRMHandler            : Branch Rollbacking: 10.207.12.21:8091:96737757669371904 96737759238041600 TccServiceTwo
tcc-two-rollback-start = 10.207.12.21:8091:96737757669371904
2021-01-29 16:33:35.016  INFO 11336 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractResourceManager      : TCC resource rollback result : true, xid: 10.207.12.21:8091:96737757669371904, branchId: 96737759238041600, resourceId: TccServiceTwo
2021-01-29 16:33:35.016  INFO 11336 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractRMHandler            : Branch Rollbacked result: PhaseTwo_Rollbacked

```

![1611908664_1_](uploads/285f6e70c5ceebf26d336b247e69bd5e/1611908664_1_.jpg)

```java
{
    "timestamp": "2021-01-29T08:33:35.028+0000",
    "status": 500,
    "error": "Internal Server Error",
    "message": "[500] during [POST] to [http://seata-tcc-rm-two/rmTwoApi/prepare] [RmTwoApi#prepare(ReqDTO)]: [{\"timestamp\":\"2021-01-29T08:33:34.984+0000\",\"status\":500,\"error\":\"Internal Server Error\",\"message\":\"org.springframework.dao.DataIntegrityViolationException: \\r\\n### Error updating database.  Cause: ja... (844 bytes)]",
    "path": "/tm/purchase"
}
```

#### 情况4：账户1 prepare成功 账户2 prepare成功

结果：逻辑上prepare阶段只要成功了commit是必须成功的 所以tcc模式 commit失败情况会一直重试(执行重试依赖root.data文件:保存在seata-server下的sessionStore下root.data)

#### 情况4.1：账户1 commit失败 账户2commit失败

结果：账户1和账户2的commit分先后，账户1的commit会一直重试不结束账户2的commit不会执行如果重启的话账户2的commit会执行

失败分析1：账户1 commit校验不通过 账户2 commit校验不通过

失败分析2：账户1 commit校验不通过 账户2 commit更新账户金额和更新转账日志失败

失败分析3：账户1 commit校验更新账户金额和更新转账日志失败 账户2 commit校验不通过

失败分析4：账户1 commit校验更新账户金额和更新转账日志失败 账户2 commit校验更新账户金额和更新转账日志失败


#### 情况4.2：账户1 commit失败 账户2commit成功

结果： 账户1 commit会一直重试 账户2 已经更新了账户金额和转账日志

失败分析1：账户1 commit校验不通过（金额不足等）

失败分析2：账户1 commit更新账户金额和更新转账日志失败



#### 情况4.3：账户1 commit成功 账户2commit失败

结果： 账户1 已经更新了账户金额和转账日志 账户2 commit会一直重试 

失败分析1：账户2 commit校验不通过（账户不存在等）

失败分析2：账户2 commit更新账户金额和更新转账日志失败

##### 针对4.1、4.2、4.3的情况
解决：上面所有的失败 可以增加重试次数校验 超过次数就报警 报警里面增加以下逻辑处理（可能会有其他更好处理）

根据全局xid查询账户1和账户2的转账记录对比各转账记录的状态

1、账户1 状态为 失败 账户2 状态为 失败  

解决：可以不处理

2、账户1 状态为成功 账户2 状态为 失败   

解决：再次执行账户2 commit逻辑（区分不同调用） 失败再次报警 人工介入

3、账户1 状态为失败 账户2 状态为成功 

解决：再次执行账户1 commit逻辑（区分不同调用） 失败再次报警 人工介入


#### 情况4.4：账户1 commit成功 账户2commit成功

##### 账户1
```java
2021-01-29 15:39:30.226  INFO 27108 --- [nio-8080-exec-3] o.a.c.c.C.[Tomcat].[localhost].[/]       : Initializing Spring DispatcherServlet 'dispatcherServlet'
2021-01-29 15:39:30.226  INFO 27108 --- [nio-8080-exec-3] o.s.web.servlet.DispatcherServlet        : Initializing Servlet 'dispatcherServlet'
2021-01-29 15:39:30.231  INFO 27108 --- [nio-8080-exec-3] o.s.web.servlet.DispatcherServlet        : Completed initialization in 5 ms
2021-01-29 15:39:30.274  INFO 27108 --- [nio-8080-exec-3] io.seata.tm.TransactionManagerHolder     : TransactionManager Singleton io.seata.tm.DefaultTransactionManager@72bacd14
2021-01-29 15:39:30.280  INFO 27108 --- [nio-8080-exec-3] i.seata.tm.api.DefaultGlobalTransaction  : Begin new global transaction [10.207.12.21:8091:96723016934764544]
tcc-one-prepare-start = 10.207.12.21:8091:96723016934764544
tcc-one-prepare-end = 10.207.12.21:8091:96723016934764544
2021-01-29 15:39:30.572  WARN 27108 --- [nio-8080-exec-3] c.f.p.t.b.interceptor.FeignInterceptor   : feign xid：10.207.12.21:8091:96723016934764544
2021-01-29 15:39:31.113  INFO 27108 --- [h_RMROLE_1_1_24] i.s.c.r.p.c.RmBranchCommitProcessor      : rm client handle branch commit process:xid=10.207.12.21:8091:96723016934764544,branchId=96723017253531648,branchType=TCC,resourceId=TccServiceOne,applicationData={"actionContext":{"action-start-time":1611905970284,"sys::prepare":"prepare","sys::rollback":"rollback","sys::commit":"commit","host-name":"192.168.56.1","reqDTO":{"amount":50,"fromUserId":"wuchp","toUserId":"xiaomin"},"actionName":"TccServiceOne"}}
2021-01-29 15:39:31.114  INFO 27108 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractRMHandler            : Branch committing: 10.207.12.21:8091:96723016934764544 96723017253531648 TccServiceOne {"actionContext":{"action-start-time":1611905970284,"sys::prepare":"prepare","sys::rollback":"rollback","sys::commit":"commit","host-name":"192.168.56.1","reqDTO":{"amount":50,"fromUserId":"wuchp","toUserId":"xiaomin"},"actionName":"TccServiceOne"}}
tcc-one-commit-start = 10.207.12.21:8091:96723016934764544
tcc-one-commit-end = 10.207.12.21:8091:96723016934764544
2021-01-29 15:39:31.172  INFO 27108 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractResourceManager      : TCC resource commit result : true, xid: 10.207.12.21:8091:96723016934764544, branchId: 96723017253531648, resourceId: TccServiceOne
2021-01-29 15:39:31.174  INFO 27108 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractRMHandler            : Branch commit result: PhaseTwo_Committed
2021-01-29 15:39:31.211  INFO 27108 --- [nio-8080-exec-3] i.seata.tm.api.DefaultGlobalTransaction  : [10.207.12.21:8091:96723016934764544] commit status: Committed
```
#### 账户2
```java
2021-01-29 15:39:30.764  INFO 14424 --- [nio-8081-exec-1] o.a.c.c.C.[Tomcat].[localhost].[/]       : Initializing Spring DispatcherServlet 'dispatcherServlet'
2021-01-29 15:39:30.764  INFO 14424 --- [nio-8081-exec-1] o.s.web.servlet.DispatcherServlet        : Initializing Servlet 'dispatcherServlet'
2021-01-29 15:39:30.771  INFO 14424 --- [nio-8081-exec-1] o.s.web.servlet.DispatcherServlet        : Completed initialization in 7 ms
tcc-two-prepare-start = 10.207.12.21:8091:96723016934764544
tcc-two-prepare-end = 10.207.12.21:8091:96723016934764544
2021-01-29 15:39:31.177  INFO 14424 --- [h_RMROLE_1_1_24] i.s.c.r.p.c.RmBranchCommitProcessor      : rm client handle branch commit process:xid=10.207.12.21:8091:96723016934764544,branchId=96723019761725440,branchType=TCC,resourceId=TccServiceTwo,applicationData={"actionContext":{"action-start-time":1611905970834,"sys::prepare":"prepare","sys::rollback":"rollback","sys::commit":"commit","host-name":"192.168.56.1","reqDTO":{"amount":50,"fromUserId":"wuchp","toUserId":"xiaomin"},"actionName":"TccServiceTwo"}}
2021-01-29 15:39:31.178  INFO 14424 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractRMHandler            : Branch committing: 10.207.12.21:8091:96723016934764544 96723019761725440 TccServiceTwo {"actionContext":{"action-start-time":1611905970834,"sys::prepare":"prepare","sys::rollback":"rollback","sys::commit":"commit","host-name":"192.168.56.1","reqDTO":{"amount":50,"fromUserId":"wuchp","toUserId":"xiaomin"},"actionName":"TccServiceTwo"}}
tcc-two-commit-start = 10.207.12.21:8091:96723016934764544
tcc-two-commit-end = 10.207.12.21:8091:96723016934764544
2021-01-29 15:39:31.207  INFO 14424 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractResourceManager      : TCC resource commit result : true, xid: 10.207.12.21:8091:96723016934764544, branchId: 96723019761725440, resourceId: TccServiceTwo
2021-01-29 15:39:31.208  INFO 14424 --- [h_RMROLE_1_1_24] io.seata.rm.AbstractRMHandler
```
![1611906607](uploads/d257996751b9de36d6f1c7dd6eb83ec4/1611906607.jpg)

```java
{
    "data": null,
    "code": 1,
    "msg": "account say: hellotrue"
}
```

## 运行案例
+ 出账账户下account表创建记录
```sql
INSERT INTO `account_one`.`account` (`id`, `user_id`, `amount`) VALUES (1, 'wuchp', 100.00);
```
+ 入账账户下account表创建记录
```sql
INSERT INTO `account_two`.`account` (`id`, `user_id`, `amount`) VALUES (1, 'xiaomin', 100.00);
```
+ 启动demo-account-one服务
+ 启动demo-account-two服务

+ 调用http://localhost:8080/tm/purchase测试分布式提交事务

# 案例操作步骤（结合案例架构图分client和server端）

# 由seata-server1.3.0或以上+ SEATA-all1.3.0+nacos1.3.2+mybatis-plus3.3.2+mysql-connect8.0.5提供支持的示例

# Client端

## 步骤 1：maven配置
```xml
<dependency>
    <groupId>com.forms.pu</groupId>
    <artifactId>pu-cloud-transaction-base</artifactId>
</dependency>
<dependency>
    <groupId>com.forms.pu</groupId>
    <artifactId>pu-cloud-db</artifactId>
</dependency>
```

## 步骤 2：seata+nacos都有的yml配置
```yaml
seata:
  enabled: true
  enable-auto-data-source-proxy: true
  tx-service-group: order-service-group
  service:
    vgroup-mapping:
      order-service-group: default
  registry:
    type: nacos
    nacos:
      server-addr: localhost:8848
      application: seata-server
      group: SEATA_GROUP
      namespace: seata
      username: nacos
      password: nacos
      cluster: default
  config:
    type: nacos
    nacos:
      server-addr: localhost:8848
      group: SEATA_GROUP
      namespace: seata
      username: nacos
      password: nacos

```
## 步骤 3：应用启动前注意配置group组（重要）

一般是application.name+gruop
在nacos上面配置每个应用的service.vgroupMapping

如本案例分别配置（应用都可以设置为同一个分组）

service.vgroupMapping.my_test_tx_group = default


# Server端

## 步骤 4：seata-server+nacos安装要点和简单步骤
1、seata-server安装参考http://seata.io/zh-cn/docs/ops/deploy-by-docker.html

2、创建服务端表，参考
https://github.com/seata/seata/tree/develop/script/server/db

3、创建服务端undo_log,参考
https://github.com/seata/seata/tree/develop/script/client/at/db

3、docker方式拉取seata-server镜像修改registry.conf（/seata-server/resources/）
![registry](uploads/cc553ff2865ebaa818029c914aad72ae/registry.png)

4、上传server配置到nacos上
拉取seata项目git clone https://github.com/seata/seata.git --depth 1
进入cd seata/script/config-center/nacos下执行

sh nacos-config.sh -h localhost -p 8848 -g SEATA_GROUP -t seata
注意：

SEATA_GROUP 对应registry.conf的group配置

seata对应registry.conf的namespace配置

打开nacos就可以看到seata项目配置都在上面

![seata-server-nacos](uploads/a1eaa72447550138cd9fbc9774f58204/seata-server-nacos.png)

5、TCC模式不涉及参数配置：

TCC各环节执行记录都会保存在/seata-server/sessionStore/root.data里面
如commit和rollback会一直重试，删除这个文件并且重启seata-server就可以
否则会一直重试执行


至此重新启动seata-service 服务端就好了

# 常见问题

## 问题一
```java
03:25:14.247 ERROR --- [                     main] io.seata.server.Server                   : nettyServer init error:ErrCode:500, ErrMsg:failed to req API:/nacos/v1/ns/instance after all servers([192.168.56.101:8848]) tried: ErrCode:503, ErrMsg:server is DOWN now, please try again later!
==>
java.lang.RuntimeException: ErrCode:500, ErrMsg:failed to req API:/nacos/v1/ns/instance after all servers([192.168.56.101:8848]) tried: ErrCode:503, ErrMsg:server is DOWN now, please try again later!
        at io.seata.core.rpc.netty.NettyServerBootstrap.start(NettyServerBootstrap.java:157) ~[seata-core-1.4.0.jar:na]
        at io.seata.core.rpc.netty.AbstractNettyRemotingServer.init(AbstractNettyRemotingServer.java:55) ~[seata-core-1.4.0.jar:na]
        at io.seata.core.rpc.netty.NettyRemotingServer.init(NettyRemotingServer.java:52) ~[seata-core-1.4.0.jar:na]
        at io.seata.server.Server.main(Server.java:102) ~[classes/:na]
Caused by: com.alibaba.nacos.api.exception.NacosException: failed to req API:/nacos/v1/ns/instance after all servers([192.168.56.101:8848]) tried: ErrCode:503, ErrMsg:server is DOWN now, please try again later!
        at com.alibaba.nacos.client.naming.net.NamingProxy.reqApi(NamingProxy.java:552) ~[nacos-client-1.3.3.jar:na]
        at com.alibaba.nacos.client.naming.net.NamingProxy.reqApi(NamingProxy.java:491) ~[nacos-client-1.3.3.jar:na]
        at com.alibaba.nacos.client.naming.net.NamingProxy.reqApi(NamingProxy.java:486) ~[nacos-client-1.3.3.jar:na]
        at com.alibaba.nacos.client.naming.net.NamingProxy.registerService(NamingProxy.java:239) ~[nacos-client-1.3.3.jar:na]
        at com.alibaba.nacos.client.naming.NacosNamingService.registerInstance(NacosNamingService.java:200) ~[nacos-client-1.3.3.jar:na]
        at com.alibaba.nacos.client.naming.NacosNamingService.registerInstance(NacosNamingService.java:185) ~[nacos-client-1.3.3.jar:na]
        at io.seata.discovery.registry.nacos.NacosRegistryServiceImpl.register(NacosRegistryServiceImpl.java:85) ~[seata-discovery-nacos-1.4.0.jar:na]
        at io.seata.core.rpc.netty.NettyServerBootstrap.start(NettyServerBootstrap.java:153) ~[seata-core-1.4.0.jar:na]
        ... 3 common frames omitted
<==
```

解决：

原因是nacos服务器过载，删掉nacos文件夹下的data文件夹再重启Nacos即可解决

## 问题二
```java
seata :no available service ‘null‘ found, please make sure registry config correct
```

解决：

查看项目设置的group是否在nacos定义了相应属性
service.vgroupMapping.group（如：account-service-group）=default
特别注意nacos里面的group和应用yml里面配置的要保存一致

可以通过url获取nacos配置的属性value

http://localhost:8848/nacos/v1/cs/configs?dataId=service.vgroupMapping.order-service-group&group=SEATA_GROUP&tenant=seata&username=nacos&password=nacos

dataId指属性字段key

group 指nacos配置字段的group

tenant 指字段属于那个命名空间

username指登录nacos的账号

password指登录nacos的密码

## 问题三
```java
no available service ‘default‘ found, please make sure registry config corre seata
```

解决：

1、配置错误
可以跟踪NacosRegistryServiceImpl.lookup("key")去看配置是否一致

2、版本错误 客户端与服务端版本不一致
注意seata-service和自己应用引用的seata版本是否一致

## TCC环境问题跟踪

### 特殊情况1：空回滚

什么是空回滚？空回滚就是对于一个分布式事务，在没有调用 TCC 资源 prepare方法的情况下，调用了二阶段的 rollback方法，rollback方法需要识别出这是一个空回滚，然后直接返回成功

解决：校验是否存在转账日志 ，没有就插入一条状态为-1的转账记录，等prepare再执行的时候会出现插入重复失败（不会再执行rollback）

### 特殊情况2：幂等

某些情况下commit和rollback会重复执行多次或者一直执行

解决：增加commit和rollback的幂等，查询转账记录for update 如果转账记录状态为成功或者已回滚就直接返回


### 特殊情况3：悬挂

悬挂就是对于一个分布式事务，其二阶段 rollback接口比 prepare接口先执行。因为允许空回滚的原因，rollback接口认为 prepare接口没执行，空回滚直接返回成功，对于 Seata 框架来说，认为分布式事务的二阶段接口已经执行成功，整个分布式事务就结束了。但是这之后 prepare方法才真正开始执行，预留业务资源，前面提到事务并发控制的业务加锁，对于一个 prepare方法预留的业务资源，只有该分布式事务才能使用，然而 Seata 框架认为该分布式事务已经结束，也就是说，当出现这种情况时，该分布式事务第一阶段预留的业务资源就再也没有人能够处理了，对于这种情况，我们就称为悬挂，即业务资源预留后没法继续处理

解决：梳理清楚prepare和rollback的业务逻辑避免出现预留资源没有办法处理的现象，当前例子增加了转账记录来避免这个问题：在rollback插入失败记录 等prepare插入的时候出现重复插入而失败

# 案例项目源代码
*http://10.31.55.10:18080/forms_hlw_pds/pds/-/tree/master/pu-cloud-demo/demo-transaction-tcc*

# 适应场景
 对数据比较严格的分布式事务中，比如银行转账的tcc业务拆分等。