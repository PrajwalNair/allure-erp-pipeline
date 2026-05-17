package com.allure.pipeline;

import com.allure.pipeline.service.AuthService;
import com.allure.pipeline.service.OrderPipelineService;
import com.allure.pipeline.service.ProductPipelineService;
import com.allure.pipeline.util.FailedRecordLogger;
import com.allure.pipeline.util.RateLimiter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * AllureCommerce ERP Integration Pipeline — Main Entry Point
 *
 * Processing order per API spec:
 *   1. Authenticate → obtain Bearer token
 *   2. Products pipeline (products must exist before orders reference them)
 *   3. Orders pipeline (customer lookup/create + order dedup + push)
 *   4. Log results
 */
public class AllurePipelineMain {

    private static final Logger log = LoggerFactory.getLogger(AllurePipelineMain.class);

    // Input CSV paths — override via env variables if needed
    static final String PRODUCTS_CSV = System.getenv().getOrDefault(
            "PRODUCTS_CSV", "data/allure_products_RAW.csv");
    static final String ORDERS_CSV = System.getenv().getOrDefault(
            "ORDERS_CSV", "data/allure_orders_RAW.csv");

    // ERP base URL
    static final String ERP_BASE_URL = System.getenv().getOrDefault(
            "ERP_BASE_URL", "https://allurecommerce-erp.onrender.com");

    public static void main(String[] args) {
        log.info("=======================================================");
        log.info("  AllureCommerce ERP Integration Pipeline  v1.0");
        log.info("=======================================================");
        log.info("ERP Base URL : {}", ERP_BASE_URL);
        log.info("Products CSV : {}", PRODUCTS_CSV);
        log.info("Orders CSV   : {}", ORDERS_CSV);

        // Shared components
        RateLimiter rateLimiter = new RateLimiter(55); // stay under 60/min limit
        FailedRecordLogger failedLogger = new FailedRecordLogger("output/failed_records.csv");
        AuthService authService = new AuthService(ERP_BASE_URL, rateLimiter);

        // Step 1: Authenticate
        log.info("STEP 1 — Authenticating with ERP...");
        boolean authed = authService.authenticate();
        if (!authed) {
            log.error("Authentication failed. Aborting pipeline.");
            System.exit(1);
        }
        log.info("Authentication successful.");

        // Step 2: Products Pipeline
        log.info("STEP 2 — Starting Products Pipeline...");
        ProductPipelineService productPipeline = new ProductPipelineService(
                ERP_BASE_URL, authService, rateLimiter, failedLogger);
        int[] productResult = productPipeline.run(PRODUCTS_CSV);
        log.info("Products — Pushed: {}, Skipped (dup): {}, Failed: {}",
                productResult[0], productResult[1], productResult[2]);

        // Step 3: Orders Pipeline
        log.info("STEP 3 — Starting Orders Pipeline...");
        OrderPipelineService orderPipeline = new OrderPipelineService(
                ERP_BASE_URL, authService, rateLimiter, failedLogger);
        int[] orderResult = orderPipeline.run(ORDERS_CSV);
        log.info("Orders — Pushed: {}, Skipped (dup/filtered): {}, Failed: {}",
                orderResult[0], orderResult[1], orderResult[2]);

        // Step 4: Final summary
        log.info("=======================================================");
        log.info("  PIPELINE COMPLETE");
        log.info("  Products  → pushed={}, skipped={}, failed={}",
                productResult[0], productResult[1], productResult[2]);
        log.info("  Orders    → pushed={}, skipped={}, failed={}",
                orderResult[0], orderResult[1], orderResult[2]);
        log.info("  Failed records written to: output/failed_records.csv");
        log.info("=======================================================");

        failedLogger.close();
    }
}
