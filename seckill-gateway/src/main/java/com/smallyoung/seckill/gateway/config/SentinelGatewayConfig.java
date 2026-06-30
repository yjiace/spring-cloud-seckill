package com.smallyoung.seckill.gateway.config;

import com.alibaba.csp.sentinel.adapter.gateway.common.SentinelGatewayConstants;
import com.alibaba.csp.sentinel.adapter.gateway.common.rule.GatewayFlowRule;
import com.alibaba.csp.sentinel.adapter.gateway.common.rule.GatewayParamFlowItem;
import com.alibaba.csp.sentinel.adapter.gateway.common.rule.GatewayRuleManager;
import com.alibaba.csp.sentinel.slots.block.RuleConstant;
import jakarta.annotation.PostConstruct;
import org.springframework.context.annotation.Configuration;

import java.util.HashSet;
import java.util.Set;

/**
 * 【网关层核心配置】
 * Sentinel 秒杀网关限流规则配置类
 * 
 * 作用：在请求进入微服务内部之前，直接在网关层将恶意刷单、超出系统处理能力的无效请求拦截掉。
 * 这是整个秒杀系统的第一道，也是最重要的防线。
 */
@Configuration
public class SentinelGatewayConfig {

    /**
     * @PostConstruct 注解表明在当前 Spring Bean 初始化完成后自动执行该方法。
     *                在这里我们手动通过代码的方式往 Sentinel 注入限流规则。
     *                （生产环境中，通常会连接 Nacos 等配置中心进行规则的动态下发，无需硬编码）
     */
    @PostConstruct
    public void initGatewayRules() {
        Set<GatewayFlowRule> rules = new HashSet<>();

        /*
         * 规则1：全局接口限流控制（大坝拦截）
         * 针对 "/seckill/**" 路由的整体 QPS 限制。
         * 假设我们的 Redis 集群和 MQ 消费者组合起来最高能承受 10 万的并发。
         * 那么将此处的阈值设置为 100000。在一秒内，第 100001 个请求会被直接拒绝。
         */
        GatewayFlowRule seckillRule = new GatewayFlowRule("seckill-route")
                .setCount(100000) // 阈值：每秒最多允许 100000 个请求通过
                .setIntervalSec(1) // 统计时间窗口：1秒
                .setControlBehavior(RuleConstant.CONTROL_BEHAVIOR_DEFAULT); // 限流行为：快速失败（直接返回配置的 429 响应）

        /*
         * 规则2：单用户(IP)防刷限流（防黄牛）
         * 针对单一 IP 地址进行限流判断。
         * 黄牛经常使用脚本在一秒内发送成百上千次请求抢占库存。
         * 我们限制同一个 IP 一秒钟内最多只能发送 100 次请求（压测时放宽，真实场景建议设为 5 以内）。
         */
        GatewayFlowRule ipRule = new GatewayFlowRule("seckill-route")
                .setCount(100) // 阈值：单个参数（IP）每秒最多 100 个请求
                .setIntervalSec(1) // 统计时间窗口：1秒
                .setParamItem(
                        new GatewayParamFlowItem()
                                // 提取规则：按照客户端真实 IP 作为参数进行分别统计和限流
                                .setParseStrategy(SentinelGatewayConstants.PARAM_PARSE_STRATEGY_CLIENT_IP));

        // 将制定的两条规则加入规则集
        rules.add(seckillRule);
        rules.add(ipRule);

        // 调用 Sentinel 提供的规则管理器，将规则加载到内存使其生效
        GatewayRuleManager.loadRules(rules);
    }
}
