package mes.app.cms.service;

import lombok.extern.slf4j.Slf4j;
import mes.app.common.TenantContext;
import mes.domain.services.SqlRunner;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.util.StringUtils;

import java.time.LocalDate;
import java.time.YearMonth;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.stream.Collectors;

@Slf4j
@Service
public class CmsBillingService {

    @Autowired
    SqlRunner sqlRunner;

    @Autowired
    CmsHolidayService cmsHolidayService;

    @Autowired
    private CmsMemberService cmsMemberService;

    /** 청구 목록 조회 (페이징) */
    public Map<String, Object> getBillingList(String billingYm, String sendDateFrom, String sendDateTo,
                                              String memberName, String status, String deductType,
                                              int page, int size) {
        return getBillingList(billingYm, sendDateFrom, sendDateTo, null, memberName, status, deductType, page, size);
    }

    /** dateType: SEND(출금신청일, 기본) / DEDUCT(출금일) — 기간 검색 기준 컬럼 */
    public Map<String, Object> getBillingList(String billingYm, String sendDateFrom, String sendDateTo, String dateType,
                                              String memberName, String status, String deductType,
                                              int page, int size) {
        String dateCol = dateColumn(dateType);
        String spjangcd = TenantContext.get();
        var param = new org.springframework.jdbc.core.namedparam.MapSqlParameterSource();
        param.addValue("spjangcd", spjangcd);
        param.addValue("deductType", deductType != null ? deductType : "EB");

        String baseWhere =
                "  FROM cms_billing b" +
                        "  LEFT JOIN cms_bank_code bc ON bc.bank_code = b.bank_code" +
                        "  LEFT JOIN cms_member m ON m.id = b.member_id" +
                        "  WHERE b.spjangcd    = :spjangcd" +
                        "    AND b.deduct_type = :deductType";

        String filters = "";
        if (StringUtils.hasText(sendDateFrom) && StringUtils.hasText(sendDateTo)) {
            filters += " AND b." + dateCol + " BETWEEN :sendDateFrom AND :sendDateTo";
            param.addValue("sendDateFrom", sendDateFrom);
            param.addValue("sendDateTo",   sendDateTo);
        } else if (StringUtils.hasText(sendDateFrom)) {
            filters += " AND b." + dateCol + " >= :sendDateFrom";
            param.addValue("sendDateFrom", sendDateFrom);
        } else if (StringUtils.hasText(sendDateTo)) {
            filters += " AND b." + dateCol + " <= :sendDateTo";
            param.addValue("sendDateTo", sendDateTo);
        }
        if (StringUtils.hasText(memberName)) {
            filters += " AND b.member_name LIKE '%' || :memberName || '%'";
            param.addValue("memberName", memberName);
        }
        if (StringUtils.hasText(status)) {
            filters += " AND b.status = :status";
            param.addValue("status", status);
        } else {
            filters += " AND b.status IN ('PENDING', 'REQUESTED', 'CANCEL')";
        }

        Map<String, Object> aggRow = sqlRunner.getRow(
                "SELECT COUNT(*) AS cnt, COALESCE(SUM(b.billing_amount),0) AS total_amount" +
                        baseWhere + filters, param);
        long totalCount  = aggRow != null ? ((Number) aggRow.get("cnt")).longValue()          : 0L;
        long totalAmount = aggRow != null ? ((Number) aggRow.get("total_amount")).longValue() : 0L;

        String dataSql =
                "SELECT b.id, b.billing_ym, b.billing_seq, b.member_id, b.member_name," +
                        "       m.member_no, m.id_number, m.biz_no, m.resident_no," +
                        "       b.bank_code, bc.bank_name, b.bank_account," +
                        "       b.account_holder, b.billing_amount, b.deduct_day, b.deduct_date," +
                        "       b.send_date, b.status, b.result_code, b.result_msg, b.result_date," +
                        "       b.memo, b.print_suffix, b._created, b._modified," +
                        "       CASE WHEN EXISTS (" +
                        "           SELECT 1 FROM cms_billing rb" +
                        "           WHERE rb.spjangcd = b.spjangcd AND rb.id > b.id" +
                        "             AND rb.status <> 'CANCEL'" +
                        "             AND ( (b.erp_mis_key IS NOT NULL AND rb.erp_mis_key = b.erp_mis_key)" +
                        "                OR (b.erp_mis_key IS NULL AND rb.member_id = b.member_id" +
                        "                    AND rb.memo LIKE b.deduct_date || ' 불능 / 재청구%'" +
                        "                    AND rb.deduct_date > b.deduct_date) )" +
                        "       ) THEN 'Y' ELSE 'N' END AS recharged_yn" +
                        baseWhere + filters +
                        // 같은 출금일자끼리는 납부자명 가나다순. 한글 완성형은 유니코드 코드포인트
                        // 순서가 곧 가나다순이라 별도 COLLATE 없이 정렬된다. 동명이인은 청구번호로 확정.
                        " ORDER BY b.deduct_date, b.member_name, b.billing_seq" +
                        " LIMIT :pgSize OFFSET :pgOffset";

        param.addValue("pgSize",   size);
        param.addValue("pgOffset", (long) page * size);
        List<Map<String, Object>> rows = sqlRunner.getRows(dataSql, param);

        var result = new java.util.HashMap<String, Object>();
        result.put("data", rows);
        result.put("totalCount",  totalCount);
        result.put("totalAmount", totalAmount);
        // 통장기재내용 앞부분(결제원 신고 문구). 화면에서 남은 바이트를 계산하는 데 쓴다.
        Map<String, Object> cms = sqlRunner.getRow(/* skip_tenant_check */
                "SELECT cms_description FROM tb_xa012_cms WHERE spjangcd = :spjangcd LIMIT 1",
                new MapSqlParameterSource("spjangcd", spjangcd));
        result.put("cmsDescription", cms != null ? str(cms.get("cms_description")) : "");
        return result;
    }

    /**
     * 검색조건에 해당하는 '전체' 청구 id 목록.
     * 그리드 전체선택은 화면에 로드된 행(페이징 10건 / 무한스크롤 누적분)만 잡히므로,
     * 조건에 맞는 대상 전체를 잡으려면 서버에서 id 를 받아와야 한다.
     * 액션(재전송·출금일 변경·통장기재)은 PENDING 만 대상이라 여기서도 같은 기준으로 거른다.
     */
    /** 목록 기간검색 기준 컬럼. 값은 고정 문자열만 반환(SQL 주입 방지) */
    private static String dateColumn(String dateType) {
        return "DEDUCT".equalsIgnoreCase(dateType) ? "deduct_date" : "send_date";
    }

    public List<Long> getBillingIds(String billingYm, String sendDateFrom, String sendDateTo,
                                    String memberName, String status, String deductType) {
        return getBillingIds(billingYm, sendDateFrom, sendDateTo, null, memberName, status, deductType);
    }

    public List<Long> getBillingIds(String billingYm, String sendDateFrom, String sendDateTo, String dateType,
                                    String memberName, String status, String deductType) {
        String dateCol = dateColumn(dateType);
        String spjangcd = TenantContext.get();
        var param = new MapSqlParameterSource();
        param.addValue("spjangcd", spjangcd);
        param.addValue("deductType", deductType != null ? deductType : "EB");

        String sql = "SELECT b.id FROM cms_billing b"
                + " WHERE b.spjangcd = :spjangcd AND b.deduct_type = :deductType"
                + " AND b.status = 'PENDING'";

        if (StringUtils.hasText(sendDateFrom) && StringUtils.hasText(sendDateTo)) {
            sql += " AND b." + dateCol + " BETWEEN :sendDateFrom AND :sendDateTo";
            param.addValue("sendDateFrom", sendDateFrom);
            param.addValue("sendDateTo",   sendDateTo);
        } else if (StringUtils.hasText(sendDateFrom)) {
            sql += " AND b." + dateCol + " >= :sendDateFrom";
            param.addValue("sendDateFrom", sendDateFrom);
        } else if (StringUtils.hasText(sendDateTo)) {
            sql += " AND b." + dateCol + " <= :sendDateTo";
            param.addValue("sendDateTo", sendDateTo);
        }
        if (StringUtils.hasText(memberName)) {
            sql += " AND b.member_name LIKE '%' || :memberName || '%'";
            param.addValue("memberName", memberName);
        }
        if (StringUtils.hasText(billingYm)) {
            sql += " AND b.billing_ym = :billingYm";
            param.addValue("billingYm", billingYm);
        }
        sql += " ORDER BY b.id";

        return sqlRunner.getRows(/* skip_tenant_check */ sql, param).stream()
                .map(r -> ((Number) r.get("id")).longValue())
                .collect(Collectors.toList());
    }

    /** 청구 단건 조회 */
    public Map<String, Object> getBilling(Long id) {
        String spjangcd = TenantContext.get();
        var param = new org.springframework.jdbc.core.namedparam.MapSqlParameterSource();
        param.addValue("id", id);
        param.addValue("spjangcd", spjangcd);

        String sql = """
                SELECT b.id
                     , b.billing_ym
                     , b.billing_seq
                     , b.member_id
                     , b.member_name
                     , b.bank_code
                     , bc.bank_name
                     , b.bank_account
                     , b.account_holder
                     , b.billing_amount
                     , b.deduct_day
                     , b.deduct_date
                     , b.send_date
                     , b.status
                     , b.result_code
                     , b.result_msg
                     , b.result_date
                     , b.memo
                FROM cms_billing b
                LEFT JOIN cms_bank_code bc ON bc.bank_code = b.bank_code
                WHERE b.id = :id AND b.spjangcd = :spjangcd
                """;
        return sqlRunner.getRow(sql, param);
    }

    /**
     * 청구 저장 (신규/수정) - 중지 기간 체크 추가됨
     */
    public Long saveBilling(Long id, String billingYm, String memberId,
                            String memberName, String bankCode, String bankAccount,
                            String accountHolder, Long billingAmount,
                            String deductDay, String deductDate,
                            String status, String memo, String deductType, String userId) {
        String spjangcd = TenantContext.get();

        log.info("[CmsBillingService] saveBilling - id:{} memberId:{} deductDate:{}", id, memberId, deductDate);
        // ⭐ 수동 청구: memberId가 있고 신규 저장일 때 중지 기간 체크
        if (id == null && StringUtils.hasText(memberId)) {
            try {
                Long memberIdLong = Long.parseLong(memberId);
                Map<String, Object> member = cmsMemberService.getMember(memberIdLong);

                if (member != null) {
                    PauseCheckResult pauseResult = checkPausePeriod(member, deductDate);
                    if (pauseResult.isPaused) {
                        log.warn("[CmsBillingService] 중지 기간 경고 - memberId: {}, deductDate: {}, pausePeriod: {}",
                                memberId, deductDate, pauseResult.displayText);
                        throw new IllegalStateException(
                                "이 납부자는 현재 중지 기간입니다. (" + pauseResult.displayText + ") " +
                                        "계속 청구하시겠습니까?"
                        );
                    }

                    // 인증 여부 체크 추가
                    String agreeYn = member.get("agree_yn") != null ? member.get("agree_yn").toString() : "N";
                    if (!"Y".equals(agreeYn)) {
                        throw new IllegalStateException("출금이체 동의가 완료되지 않은 납부자입니다.");
                    }
                }
            } catch (NumberFormatException e) {
                log.error("[CmsBillingService] memberId 파싱 오류: {}", memberId);
            }
        }

        var param = new org.springframework.jdbc.core.namedparam.MapSqlParameterSource();
        param.addValue("spjangcd", spjangcd);
        param.addValue("billingYm", billingYm);
        param.addValue("memberId", memberId != null ? Long.parseLong(memberId) : null);
        param.addValue("memberName", memberName);
        param.addValue("bankCode", bankCode);
        param.addValue("bankAccount", bankAccount);
        param.addValue("accountHolder", accountHolder);
        param.addValue("billingAmount", billingAmount);
        param.addValue("deductDay", deductDay);
        param.addValue("deductDate", deductDate);
        param.addValue("status", status != null ? status : "PENDING");
        param.addValue("memo", memo);
        param.addValue("deductType", deductType != null ? deductType : "EB");
        param.addValue("userId", userId);
        String effectiveDeductType = deductType != null ? deductType : "EB";
        if (StringUtils.hasText(deductDate)) {
            param.addValue("sendDate", calcSendDate(deductDate, effectiveDeductType));
        } else {
            param.addValue("sendDate", null);
        }

        if (id == null) {
            // 중복 청구 체크
//            if (StringUtils.hasText(memberId) && StringUtils.hasText(deductDate)) {
//                List<Map<String, Object>> dup = sqlRunner.getRows(/* skip_tenant_check */
//                        """
//                        SELECT 1 FROM cms_billing
//                        WHERE spjangcd  = :spjangcd
//                          AND member_id = :memberId
//                          AND deduct_date = :deductDate
//                          AND status NOT IN ('CANCEL', 'FAIL', 'ERROR')
//                        """,
//                        new org.springframework.jdbc.core.namedparam.MapSqlParameterSource()
//                                .addValue("spjangcd",   spjangcd)
//                                .addValue("memberId",   Long.parseLong(memberId))
//                                .addValue("deductDate", deductDate));
//                if (!dup.isEmpty()) {
//                    log.warn("[saveBilling] 중복 청구 차단 memberId={} deductDate={}", memberId, deductDate);
//                    throw new IllegalStateException("동일한 출금일에 이미 청구가 존재합니다.");
//                }
//            }

            // 청구번호 채번
            String billingSeq = generateBillingSeq(spjangcd, billingYm);
            param.addValue("billingSeq", billingSeq);

            String sql = """
                INSERT INTO cms_billing (
                    spjangcd, billing_ym, billing_seq,
                    member_id, member_name, bank_code, bank_account, account_holder,
                    billing_amount, deduct_day, deduct_date, send_date,
                    deduct_type, status, memo,
                    _creater_id, _created, _modifier_id, _modified
                ) VALUES (
                    :spjangcd, :billingYm, :billingSeq,
                    :memberId, :memberName, :bankCode, :bankAccount, :accountHolder,
                    :billingAmount, :deductDay, :deductDate, :sendDate,
                    :deductType, :status, :memo,
                    :userId, NOW(), :userId, NOW()
                ) RETURNING id
                """;
            Map<String, Object> row = sqlRunner.getRow(sql, param);
            if (row == null) return null;
            return ((Number) row.get("id")).longValue();
        } else {
            param.addValue("id", id);

            // 수정 시: 기존 청구신청일이 있으면 그대로 유지 (자동 재계산 금지)
            Map<String, Object> cur = sqlRunner.getRow(
                    "SELECT send_date FROM cms_billing WHERE id = :id AND spjangcd = :spjangcd",
                    new org.springframework.jdbc.core.namedparam.MapSqlParameterSource()
                            .addValue("id", id).addValue("spjangcd", spjangcd));
            if (cur != null && cur.get("send_date") != null
                    && StringUtils.hasText(cur.get("send_date").toString())) {
                param.addValue("sendDate", cur.get("send_date").toString());
            }

            String sql = """
                UPDATE cms_billing SET
                    member_name    = :memberName,
                    bank_code      = :bankCode,
                    bank_account   = :bankAccount,
                    account_holder = :accountHolder,
                    billing_amount = :billingAmount,
                    deduct_day     = :deductDay,
                    deduct_date    = :deductDate,
                    send_date      = :sendDate,
                    status         = :status,
                    memo           = :memo,
                    _modifier_id   = :userId,
                    _modified      = NOW()
                WHERE id = :id AND spjangcd = :spjangcd
                """;
            int affected = sqlRunner.execute(sql, param);
            return affected > 0 ? id : null;
        }
    }

    /**
     * 청구 강제 저장 (중지 기간이어도 진행)
     * - 사용자가 경고 후 "확인" 클릭했을 때 호출
     * - 메모에 "[강제 청구]" 추가
     */
    public Long saveBillingForce(Long id, String billingYm, String memberId,
                                 String memberName, String bankCode, String bankAccount,
                                 String accountHolder, Long billingAmount,
                                 String deductDay, String deductDate,
                                 String status, String memo, String deductType, String userId) {
        // 중지 기간 체크 스킵
        // 메모에 "[강제 청구]" 추가
        String forceMemo = "[강제 청구] " + (StringUtils.hasText(memo) ? memo : "");

        log.warn("[CmsBillingService] 강제 청구 생성 - memberId: {}, deductDate: {}, memo: {}",
                memberId, deductDate, forceMemo);

        // 기존 saveBilling 로직 실행 (중지 기간 체크 없음)
        return saveBillingWithoutPauseCheck(id, billingYm, memberId, memberName, bankCode,
                bankAccount, accountHolder, billingAmount, deductDay, deductDate,
                status, forceMemo, deductType, userId);
    }

    /**
     * 청구 저장 (중지 기간 체크 제외 버전)
     * - saveBillingForce()에서만 호출
     */
    private Long saveBillingWithoutPauseCheck(Long id, String billingYm, String memberId,
                                              String memberName, String bankCode, String bankAccount,
                                              String accountHolder, Long billingAmount,
                                              String deductDay, String deductDate,
                                              String status, String memo, String deductType, String userId) {
        String spjangcd = TenantContext.get();
        var param = new org.springframework.jdbc.core.namedparam.MapSqlParameterSource();
        param.addValue("spjangcd", spjangcd);
        param.addValue("billingYm", billingYm);
        param.addValue("memberId", memberId != null ? Long.parseLong(memberId) : null);
        param.addValue("memberName", memberName);
        param.addValue("bankCode", bankCode);
        param.addValue("bankAccount", bankAccount);
        param.addValue("accountHolder", accountHolder);
        param.addValue("billingAmount", billingAmount);
        param.addValue("deductDay", deductDay);
        param.addValue("deductDate", deductDate);
        param.addValue("status", status != null ? status : "PENDING");
        param.addValue("memo", memo);
        param.addValue("deductType", deductType != null ? deductType : "EB");
        param.addValue("userId", userId);
        String effectiveDeductType = deductType != null ? deductType : "EB";
        if (StringUtils.hasText(deductDate)) {
            param.addValue("sendDate", calcSendDate(deductDate, effectiveDeductType));
        } else {
            param.addValue("sendDate", null);
        }

        if (id == null) {
            // 중복 청구 체크
//            if (StringUtils.hasText(memberId) && StringUtils.hasText(deductDate)) {
//                List<Map<String, Object>> dup = sqlRunner.getRows(/* skip_tenant_check */
//                        """
//                        SELECT 1 FROM cms_billing
//                        WHERE spjangcd  = :spjangcd
//                          AND member_id = :memberId
//                          AND deduct_date = :deductDate
//                          AND status NOT IN ('CANCEL', 'FAIL', 'ERROR')
//                        """,
//                        new org.springframework.jdbc.core.namedparam.MapSqlParameterSource()
//                                .addValue("spjangcd",   spjangcd)
//                                .addValue("memberId",   Long.parseLong(memberId))
//                                .addValue("deductDate", deductDate));
//                if (!dup.isEmpty()) {
//                    log.warn("[saveBillingWithoutPauseCheck] 중복 청구 차단 memberId={} deductDate={}", memberId, deductDate);
//                    throw new IllegalStateException("동일한 출금일에 이미 청구가 존재합니다.");
//                }
//            }

            String billingSeq = generateBillingSeq(spjangcd, billingYm);
            param.addValue("billingSeq", billingSeq);

            String sql = """
                INSERT INTO cms_billing (
                    spjangcd, billing_ym, billing_seq,
                    member_id, member_name, bank_code, bank_account, account_holder,
                    billing_amount, deduct_day, deduct_date, send_date,
                    deduct_type, status, memo,
                    _creater_id, _created, _modifier_id, _modified
                ) VALUES (
                    :spjangcd, :billingYm, :billingSeq,
                    :memberId, :memberName, :bankCode, :bankAccount, :accountHolder,
                    :billingAmount, :deductDay, :deductDate, :sendDate,
                    :deductType, :status, :memo,
                    :userId, NOW(), :userId, NOW()
                ) RETURNING id
                """;
            Map<String, Object> row = sqlRunner.getRow(sql, param);
            if (row == null) return null;
            return ((Number) row.get("id")).longValue();
        } else {
            param.addValue("id", id);

            // 수정 시: 기존 청구신청일이 있으면 그대로 유지 (자동 재계산 금지)
            Map<String, Object> cur = sqlRunner.getRow(
                    "SELECT send_date FROM cms_billing WHERE id = :id AND spjangcd = :spjangcd",
                    new org.springframework.jdbc.core.namedparam.MapSqlParameterSource()
                            .addValue("id", id).addValue("spjangcd", spjangcd));
            if (cur != null && cur.get("send_date") != null
                    && StringUtils.hasText(cur.get("send_date").toString())) {
                param.addValue("sendDate", cur.get("send_date").toString());
            }

            String sql = """
                UPDATE cms_billing SET
                    member_name    = :memberName,
                    bank_code      = :bankCode,
                    bank_account   = :bankAccount,
                    account_holder = :accountHolder,
                    billing_amount = :billingAmount,
                    deduct_day     = :deductDay,
                    deduct_date    = :deductDate,
                    send_date      = :sendDate,
                    status         = :status,
                    memo           = :memo,
                    _modifier_id   = :userId,
                    _modified      = NOW()
                WHERE id = :id AND spjangcd = :spjangcd
                """;
            int affected = sqlRunner.execute(sql, param);
            return affected > 0 ? id : null;
        }
    }

    /** 청구 삭제 */
    public boolean deleteBilling(Long id) {
        String spjangcd = TenantContext.get();
        var param = new org.springframework.jdbc.core.namedparam.MapSqlParameterSource();
        param.addValue("id", id);
        param.addValue("spjangcd", spjangcd);

        String sql = """
                DELETE FROM cms_billing WHERE id = :id AND spjangcd = :spjangcd AND status = 'PENDING'
                """;
        return sqlRunner.execute(sql, param) > 0;
    }

    // ──────────────────────────────────────────────────────────────────
    // ⭐ 중지 기간 체크 관련 메서드 (새로 추가됨)
    // ──────────────────────────────────────────────────────────────────

    /**
     * 중지 기간 체크 결과 클래스
     */
    private static class PauseCheckResult {
        boolean isPaused;
        String displayText;  // UI에 표시할 메시지

        PauseCheckResult(boolean isPaused, String displayText) {
            this.isPaused = isPaused;
            this.displayText = displayText;
        }
    }

    /**
     * 중지 기간 체크 (수동 청구용)
     * - 출금일이 중지 기간 범위 내인지 확인
     * - 중지 기간이면 PauseCheckResult(true, "중지기간: xxx ~ yyy") 반환
     */
    private PauseCheckResult checkPausePeriod(Map<String, Object> member, String deductDate) {
        String pauseStartDate = objToStr(member.get("pause_start_date"));
        String pauseEndDate   = objToStr(member.get("pause_end_date"));

        if (!StringUtils.hasText(pauseStartDate) || !StringUtils.hasText(pauseEndDate)) {
            return new PauseCheckResult(false, "");
        }

        try {
            if (!StringUtils.hasText(deductDate)) return new PauseCheckResult(false, "");
            LocalDate deductLocalDate = parseFlexDate(deductDate);
            LocalDate start = parseFlexDate(pauseStartDate);
            LocalDate end   = parseFlexDate(pauseEndDate);

            boolean isPaused = !deductLocalDate.isBefore(start) && !deductLocalDate.isAfter(end);

            if (isPaused) {
                String displayText = String.format(
                        "중지기간: %s ~ %s",
                        start.format(DateTimeFormatter.ofPattern("yyyy.MM.dd")),
                        end.format(DateTimeFormatter.ofPattern("yyyy.MM.dd"))
                );
                return new PauseCheckResult(true, displayText);
            }

            return new PauseCheckResult(false, "");
        } catch (Exception e) {
            log.error("[CmsBillingService] 중지 기간 파싱 오류 - pauseStartDate: {}, pauseEndDate: {}",
                    pauseStartDate, pauseEndDate, e);
            return new PauseCheckResult(false, "");
        }
    }

    /**
     * 해당 청구년월이 납부자의 중지 기간과 겹치는지 확인 (자동생성용)
     * "오늘"이 아니라 "청구 대상 월" 기준으로 판단
     */
    private boolean isPausedInBillingMonth(Map<String, Object> member, YearMonth billingYm) {
        String pauseStartStr = objToStr(member.get("pause_start_date"));
        String pauseEndStr   = objToStr(member.get("pause_end_date"));

        if (!StringUtils.hasText(pauseStartStr) || !StringUtils.hasText(pauseEndStr)) {
            return false;
        }

        try {
            LocalDate pauseStart  = parseFlexDate(pauseStartStr);
            LocalDate pauseEnd    = parseFlexDate(pauseEndStr);
            LocalDate billingFirst = billingYm.atDay(1);
            LocalDate billingLast  = billingYm.atEndOfMonth();

            return !pauseStart.isAfter(billingLast) && !pauseEnd.isBefore(billingFirst);
        } catch (Exception e) {
            log.error("[CmsBillingService] 중지 기간 파싱 오류 - member: {}, error: {}",
                    member.get("member_name"), e.getMessage());
            return false;
        }
    }

    /** DB 반환값이 java.sql.Date, LocalDate, String 어느 타입이든 안전하게 "yyyyMMdd" String 변환 */
    private String objToStr(Object val) {
        if (val == null) return "";
        if (val instanceof java.sql.Date) {
            return ((java.sql.Date) val).toLocalDate().format(DateTimeFormatter.ofPattern("yyyyMMdd"));
        }
        if (val instanceof LocalDate) {
            return ((LocalDate) val).format(DateTimeFormatter.ofPattern("yyyyMMdd"));
        }
        return val.toString().trim();
    }

    /** "yyyyMMdd" 또는 "yyyy-MM-dd" 두 형식 모두 파싱 */
    private LocalDate parseFlexDate(String s) {
        s = s.trim();
        if (s.contains("-")) {
            return LocalDate.parse(s, DateTimeFormatter.ofPattern("yyyy-MM-dd"));
        }
        return LocalDate.parse(s, DateTimeFormatter.ofPattern("yyyyMMdd"));
    }

    /** 단건 수동등록용 billing_seq 생성 */
    private String generateBillingSeq(String spjangcd, String billingYm) {
        int seq = getNextBillingSeqNo(spjangcd, billingYm);
        return billingYm + "-" + String.format("%04d", seq);
    }

    private String calcSendDate(String deductDate, String deductType) {
        if ("EC".equals(deductType)) return deductDate;
        return cmsHolidayService.getPrevBusinessDay(
                LocalDate.parse(deductDate, DateTimeFormatter.ofPattern("yyyyMMdd"))
                        .minusDays(1).format(DateTimeFormatter.ofPattern("yyyyMMdd")));
    }

    // ─────────────────────────────────────────────────────────────
    // 엑셀 대량 업로드 (upsert)
    // ─────────────────────────────────────────────────────────────

    /** 상태 라벨(한글) → 코드 매핑 (엑셀 표시값도 허용) */
    private static final Map<String, String> STATUS_LABEL_TO_CODE = Map.of(
            "대기", "PENDING", "출금요청", "REQUESTED", "성공", "SUCCESS",
            "실패", "FAIL", "취소", "CANCEL", "오류", "ERROR");

    private static String rowStr(Map<String, Object> row, String key) {
        Object v = row.get(key);
        return v == null ? null : v.toString().trim();
    }

    /** 금액 문자열 정규화: "1,000", "1000원" → "1000" */
    private static Long parseAmount(String s) {
        if (s == null || s.isBlank()) return null;
        String digits = s.replaceAll("[^0-9-]", "");
        if (digits.isBlank() || "-".equals(digits)) return null;
        try { return Long.parseLong(digits); } catch (NumberFormatException e) { return null; }
    }

    /** 날짜 정규화: "2025-01-15", "20250115" → "20250115" (8자리만 유효) */
    private static String parseDate8(String s) {
        if (s == null) return null;
        String digits = s.replaceAll("[^0-9]", "");
        return digits.length() == 8 ? digits : null;
    }

    /** 약정일 정규화: "말일" → "99", "10일" → "10" */
    private static String parseDeductDay(String s) {
        if (s == null || s.isBlank()) return null;
        String t = s.trim();
        if (t.contains("말")) return "99";
        String digits = t.replaceAll("[^0-9]", "");
        return digits.isBlank() ? null : digits;
    }

    /** 상태 정규화: 코드 그대로거나 한글 라벨이면 코드로 변환 */
    private static String parseStatus(String s) {
        if (s == null || s.isBlank()) return null;
        String t = s.trim();
        if (STATUS_LABEL_TO_CODE.containsValue(t.toUpperCase())) return t.toUpperCase();
        return STATUS_LABEL_TO_CODE.get(t);
    }

    /**
     * 엑셀 행 배열을 upsert 처리한다.
     * @param rows 화면에서 파싱한 행 목록. 각 행 키:
     *             billing_seq, member_name, member_no, bank_name, bank_account,
     *             deduct_day, deduct_date, billing_amount, status, memo
     * @param defaultBillingYm 출금일자가 없을 때 사용할 청구년월(yyyyMM). 선택.
     * @param deductType 출금유형(기본 EB)
     * @return inserted/updated/skipped/failed 카운트와 상세 로그(details)
     */
    @Transactional
    public Map<String, Object> bulkUpsertBilling(List<Map<String, Object>> rows,
                                                 String defaultBillingYm,
                                                 String deductType,
                                                 String userId) {
        String spjangcd = TenantContext.get();
        String effDeductType = StringUtils.hasText(deductType) ? deductType : "EB";
        String defYm = defaultBillingYm != null ? defaultBillingYm.replace("-", "") : null;

        // ── 1단계: 전체 검증 & 실행 계획 수립 (DB 읽기만, 쓰기 없음) ──────────
        // Postgres는 트랜잭션 중 한 문장이 실패하면 이후 문장이 모두 중단되므로,
        // 먼저 모든 행을 검증해 실패가 하나라도 있으면 아무것도 쓰지 않고 반환한다(원자적).
        List<Map<String, Object>> details = new ArrayList<>();
        List<Runnable> writes = new ArrayList<>();
        int[] cnt = {0, 0, 0, 0}; // inserted, updated, skipped, failed

        int rowNo = 0;
        for (Map<String, Object> row : rows) {
            rowNo++;
            final int rn = rowNo;
            String billingSeq   = rowStr(row, "billing_seq");
            String memberName   = rowStr(row, "member_name");
            String memberNo     = rowStr(row, "member_no");
            String memo         = rowStr(row, "memo");
            Long   billingAmount = parseAmount(rowStr(row, "billing_amount"));
            String deductDate   = parseDate8(rowStr(row, "deduct_date"));
            // 계좌/은행/예금주/약정일/상태는 엑셀로 수정하지 않는다.
            // (계좌는 회원의 검증된 계좌 = EB13 실명확인/출금동의 기준이어야 하므로 잠금)

            if (StringUtils.hasText(billingSeq)) {
                // ── 수정: 청구번호로 기존 건을 찾아 금액/출금일자/메모만 반영 ──
                Map<String, Object> existing = sqlRunner.getRow(
                        "SELECT id, status, deduct_date, send_date, deduct_type " +
                                "FROM cms_billing WHERE spjangcd = :spjangcd AND billing_seq = :billingSeq",
                        new MapSqlParameterSource()
                                .addValue("spjangcd", spjangcd)
                                .addValue("billingSeq", billingSeq));

                if (existing == null) {
                    cnt[3]++;
                    details.add(detail(rn, billingSeq, "FAILED", "청구번호가 존재하지 않습니다."));
                    continue;
                }
                String curStatus = existing.get("status") != null ? existing.get("status").toString() : "";
                if (!"PENDING".equals(curStatus)) {
                    cnt[2]++;
                    details.add(detail(rn, billingSeq, "SKIPPED",
                            "대기(PENDING) 상태만 수정 가능(현재: " + curStatus + ")"));
                    continue;
                }

                Long id = ((Number) existing.get("id")).longValue();
                String curDeductType = existing.get("deduct_type") != null
                        ? existing.get("deduct_type").toString() : effDeductType;
                String curDeductDate = existing.get("deduct_date") != null ? existing.get("deduct_date").toString() : null;
                String newDeductDate = StringUtils.hasText(deductDate) ? deductDate : curDeductDate;
                String sendDate;
                if (StringUtils.hasText(newDeductDate) && !newDeductDate.equals(curDeductDate)) {
                    sendDate = calcSendDate(newDeductDate, curDeductType);
                } else {
                    sendDate = existing.get("send_date") != null ? existing.get("send_date").toString() : null;
                }
                final String fSendDate = sendDate, fNewDeductDate = newDeductDate;
                final Long fAmountU = billingAmount;
                final String fMemoU = memo;

                cnt[1]++;
                details.add(detail(rn, billingSeq, "UPDATED", "수정 예정 (금액/출금일자/메모)"));
                writes.add(() -> {
                    // COALESCE: 비어있는 셀은 기존값 유지. 계좌·납부자 정보는 건드리지 않음.
                    sqlRunner.execute("""
                            UPDATE cms_billing SET
                                billing_amount = COALESCE(:billingAmount, billing_amount),
                                deduct_date    = COALESCE(:deductDate, deduct_date),
                                send_date      = :sendDate,
                                memo           = COALESCE(:memo, memo),
                                _modifier_id   = :userId,
                                _modified      = NOW()
                            WHERE id = :id AND spjangcd = :spjangcd
                            """, new MapSqlParameterSource()
                            .addValue("id", id).addValue("spjangcd", spjangcd)
                            .addValue("billingAmount", fAmountU)
                            .addValue("deductDate", fNewDeductDate).addValue("sendDate", fSendDate)
                            .addValue("memo", fMemoU).addValue("userId", userId));
                });

            } else {
                // ── 신규: 납부자명(또는 납부자번호)으로 회원 매칭. 계좌는 회원에서 자동 ──
                if (!StringUtils.hasText(memberName) && !StringUtils.hasText(memberNo)) {
                    cnt[3]++;
                    details.add(detail(rn, null, "FAILED", "신규 등록에는 납부자명이 필요합니다."));
                    continue;
                }
                if (billingAmount == null) {
                    cnt[3]++;
                    details.add(detail(rn, null, "FAILED", "청구금액이 올바르지 않습니다."));
                    continue;
                }
                if (!StringUtils.hasText(deductDate)) {
                    cnt[3]++;
                    details.add(detail(rn, null, "FAILED", "출금일자가 필요합니다."));
                    continue;
                }

                // 납부자번호가 있으면 정확 매칭, 없으면 납부자명으로 매칭(동명이인 모두 대상)
                List<Map<String, Object>> members;
                if (StringUtils.hasText(memberNo)) {
                    members = sqlRunner.getRows(
                            "SELECT id, member_name, member_no, bank_code, bank_account, account_holder, deduct_day, agree_yn " +
                                    "FROM cms_member WHERE spjangcd = :spjangcd AND member_no = :memberNo",
                            new MapSqlParameterSource().addValue("spjangcd", spjangcd).addValue("memberNo", memberNo));
                } else {
                    members = sqlRunner.getRows(
                            "SELECT id, member_name, member_no, bank_code, bank_account, account_holder, deduct_day, agree_yn " +
                                    "FROM cms_member WHERE spjangcd = :spjangcd AND member_name = :memberName",
                            new MapSqlParameterSource().addValue("spjangcd", spjangcd).addValue("memberName", memberName));
                }

                if (members == null || members.isEmpty()) {
                    cnt[3]++;
                    details.add(detail(rn, null, "FAILED",
                            "일치하는 회원이 없습니다: " + (StringUtils.hasText(memberNo) ? memberNo : memberName)));
                    continue;
                }

                // 출금이체 동의(agree_yn = 'Y') 회원만 대상
                List<Map<String, Object>> agreed = new ArrayList<>();
                for (Map<String, Object> mm : members) {
                    String ay = mm.get("agree_yn") != null ? mm.get("agree_yn").toString() : "N";
                    if ("Y".equals(ay)) agreed.add(mm);
                }
                if (agreed.isEmpty()) {
                    cnt[3]++;
                    details.add(detail(rn, null, "FAILED", "출금이체 동의가 완료된 회원이 없습니다: "
                            + (StringUtils.hasText(memberNo) ? memberNo : memberName)));
                    continue;
                }

                final String billingYm  = deductDate.substring(0, 6);
                final String fDeductDate = deductDate;
                final String fSendDateN  = calcSendDate(deductDate, effDeductType);
                final Long fAmountN      = billingAmount;
                final String fMemoN      = memo;

                // 동명이인이면 매칭된 회원 수만큼 각각 청구 생성
                for (Map<String, Object> mm : agreed) {
                    final Long memberId        = ((Number) mm.get("id")).longValue();
                    final String useMemberName = mm.get("member_name") != null ? mm.get("member_name").toString() : memberName;
                    final String useBankCode   = mm.get("bank_code") != null ? mm.get("bank_code").toString() : null;
                    final String useBankAccount = mm.get("bank_account") != null ? mm.get("bank_account").toString() : null;
                    final String useHolder     = mm.get("account_holder") != null ? mm.get("account_holder").toString() : useMemberName;
                    final String useDeductDay  = mm.get("deduct_day") != null ? mm.get("deduct_day").toString() : null;
                    cnt[0]++;
                    writes.add(() -> {
                        String newSeq = generateBillingSeq(spjangcd, billingYm);
                        sqlRunner.execute("""
                                INSERT INTO cms_billing (
                                    spjangcd, billing_ym, billing_seq,
                                    member_id, member_name, bank_code, bank_account, account_holder,
                                    billing_amount, deduct_day, deduct_date, send_date,
                                    deduct_type, status, memo,
                                    _creater_id, _created, _modifier_id, _modified
                                ) VALUES (
                                    :spjangcd, :billingYm, :billingSeq,
                                    :memberId, :memberName, :bankCode, :bankAccount, :accountHolder,
                                    :billingAmount, :deductDay, :deductDate, :sendDate,
                                    :deductType, 'PENDING', :memo,
                                    :userId, NOW(), :userId, NOW()
                                )
                                """, new MapSqlParameterSource()
                                .addValue("spjangcd", spjangcd).addValue("billingYm", billingYm).addValue("billingSeq", newSeq)
                                .addValue("memberId", memberId).addValue("memberName", useMemberName)
                                .addValue("bankCode", useBankCode).addValue("bankAccount", useBankAccount)
                                .addValue("accountHolder", useHolder).addValue("billingAmount", fAmountN)
                                .addValue("deductDay", useDeductDay).addValue("deductDate", fDeductDate).addValue("sendDate", fSendDateN)
                                .addValue("deductType", effDeductType).addValue("memo", fMemoN).addValue("userId", userId));
                    });
                }
                if (agreed.size() > 1) {
                    details.add(detail(rn, null, "INSERTED",
                            "동명이인 " + agreed.size() + "명 → " + agreed.size() + "건 생성 예정 (" + memberName + ")"));
                } else {
                    details.add(detail(rn, null, "INSERTED",
                            "신규 등록 예정 (" + agreed.get(0).get("member_name") + ")"));
                }
            }
        }

        // ── 2단계: 실패가 하나라도 있으면 전체 취소(쓰기 없음), 없으면 일괄 반영 ──
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("total", rows.size());
        out.put("details", details);

        if (cnt[3] > 0) {
            // 원자성: 실패 행이 있으면 아무것도 반영하지 않음
            out.put("applied", false);
            out.put("inserted", 0);
            out.put("updated", 0);
            out.put("skipped", cnt[2]);
            out.put("failed", cnt[3]);
            out.put("plan_inserted", cnt[0]);
            out.put("plan_updated", cnt[1]);
            return out;
        }

        for (Runnable w : writes) w.run();

        out.put("applied", true);
        out.put("inserted", cnt[0]);
        out.put("updated", cnt[1]);
        out.put("skipped", cnt[2]);
        out.put("failed", 0);
        return out;
    }

    private Map<String, Object> detail(int rowNo, String billingSeq, String resultCode, String message) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("row", rowNo);
        m.put("billing_seq", billingSeq);
        m.put("result", resultCode);
        m.put("message", message);
        return m;
    }

    /** 은행명 → 은행코드 조회 (회원에 코드가 없을 때 보완용) */
    private String resolveBankCode(String bankName) {
        if (!StringUtils.hasText(bankName)) return null;
        try {
            Map<String, Object> r = sqlRunner.getRow(
                    "SELECT bank_code FROM cms_bank_code WHERE bank_name = :bankName LIMIT 1",
                    new MapSqlParameterSource().addValue("bankName", bankName.trim()));
            return r != null && r.get("bank_code") != null ? r.get("bank_code").toString() : null;
        } catch (Exception e) {
            log.warn("[bulkUpsertBilling] 은행코드 조회 실패: {}", bankName);
            return null;
        }
    }

    /** 청구 자동생성 */
    @Transactional
    public Map<String, Object> generateBilling(String billingYm, String deductType, String userId) {
        String spjangcd = TenantContext.get();

        YearMonth ym = YearMonth.parse(billingYm, DateTimeFormatter.ofPattern("yyyyMM"));
        String firstDay = ym.atDay(1).format(DateTimeFormatter.ofPattern("yyyyMMdd"));
        String lastDay  = ym.atEndOfMonth().format(DateTimeFormatter.ofPattern("yyyyMMdd"));
        String monthStr = String.valueOf(ym.getMonthValue());

        var param = new org.springframework.jdbc.core.namedparam.MapSqlParameterSource();
        param.addValue("spjangcd", spjangcd);
        param.addValue("firstDay", firstDay);
        param.addValue("lastDay", lastDay);
        param.addValue("monthStr", monthStr);

        // 자동생성 대상 납부자 조회 — 이력으로 회원을 막지 않는다 (NOT EXISTS 제거)
        String memberSql = """
            SELECT m.id
                 , m.member_name
                 , m.bank_code
                 , m.bank_account
                 , m.account_holder
                 , m.deduct_amount
                 , m.deduct_day
                 , m.pause_start_date
                 , m.pause_end_date
            FROM cms_member m
            WHERE m.spjangcd     = :spjangcd
              AND m.status       = 'ACTIVE'
              AND m.agree_yn     = 'Y'
              AND m.start_date  <= :lastDay
              AND m.end_date    >= :firstDay
              AND (
                  m.cycle_type = 'REGULAR'
                  OR (m.cycle_type = 'IRREGULAR' AND :monthStr = ANY(STRING_TO_ARRAY(m.cycle_months, ',')))
              )
            ORDER BY m.id
            """;

        List<Map<String, Object>> members = sqlRunner.getRows(memberSql, param);

        if (members.isEmpty()) {
            Map<String, Object> result = new HashMap<>();
            result.put("count", 0);
            return result;
        }

        int nextSeq = getNextBillingSeqNo(spjangcd, billingYm);

        int count = 0;
        int skippedCount = 0;
        java.time.LocalDate today = java.time.LocalDate.now();
        int nowHour = java.time.LocalTime.now().getHour();
        String todayStr = today.format(DateTimeFormatter.ofPattern("yyyyMMdd"));
        String effectiveDeductType = deductType != null ? deductType : "EB";

        for (Map<String, Object> m : members) {
            String deductDay = (String) m.get("deduct_day");
            if (deductDay == null || deductDay.isEmpty()) { skippedCount++; continue; }

            String deductDate = "99".equals(deductDay) ? lastDay : billingYm + deductDay;
            deductDate = cmsHolidayService.getNextBusinessDay(deductDate);

            // 오늘 이전 날짜 스킵
            if (deductDate.compareTo(todayStr) < 0) { skippedCount++; continue; }
            if ("EB".equals(effectiveDeductType)) {
                String deadlineDay = cmsHolidayService.getPrevBusinessDay(
                        LocalDate.parse(deductDate, DateTimeFormatter.ofPattern("yyyyMMdd"))
                                .minusDays(1).format(DateTimeFormatter.ofPattern("yyyyMMdd")));
                // (원본 유지) 마감 지난 건 자동에서는 막지 않음. 통일하려면 아래 한 줄 추가:
                // if (deadlineDay.compareTo(todayStr) < 0) { skippedCount++; continue; }
                if (deadlineDay.equals(todayStr) && nowHour >= 17) { skippedCount++; continue; }
            }
            if ("EC".equals(effectiveDeductType) && deductDate.equals(todayStr) && nowHour >= 11) { skippedCount++; continue; }

            // 중지 기간 체크
            if (isPausedInBillingMonth(m, ym)) {
                log.info("[generateBilling] 중지 기간 → 청구 생성 스킵 - memberId: {}", m.get("id"));
                skippedCount++;
                continue;
            }

            // ⭐ 중복 판정: '이번 출금일(deduct_date)'에 유효한 청구가 있을 때만 스킵
            Map<String, Object> dup = sqlRunner.getRow("""
            SELECT 1 FROM cms_billing
            WHERE spjangcd    = :spjangcd
              AND member_id   = :memberId
              AND deduct_type = :deductType
              AND deduct_date = :deductDate
              AND status IN ('PENDING','REQUESTED','SUCCESS')
              AND COALESCE(is_recharge, 'N') <> 'Y'
            LIMIT 1
            """,
                    new org.springframework.jdbc.core.namedparam.MapSqlParameterSource()
                            .addValue("spjangcd",   spjangcd)
                            .addValue("memberId",   ((Number) m.get("id")).longValue())
                            .addValue("deductType", effectiveDeductType)
                            .addValue("deductDate", deductDate));
            if (dup != null) { skippedCount++; continue; }

            String billingSeq = billingYm + "-" + String.format("%04d", nextSeq++);

            var ip = new org.springframework.jdbc.core.namedparam.MapSqlParameterSource();
            ip.addValue("spjangcd",      spjangcd);
            ip.addValue("billingYm",     billingYm);
            ip.addValue("billingSeq",    billingSeq);
            ip.addValue("memberId",      ((Number) m.get("id")).longValue());
            ip.addValue("memberName",    m.get("member_name"));
            ip.addValue("bankCode",      m.get("bank_code"));
            ip.addValue("bankAccount",   m.get("bank_account"));
            ip.addValue("accountHolder", m.get("account_holder"));
            ip.addValue("billingAmount", m.get("deduct_amount"));
            ip.addValue("deductDay",     deductDay);
            ip.addValue("deductDate",    deductDate);
            ip.addValue("deductType",    effectiveDeductType);
            ip.addValue("userId",        userId);
            ip.addValue("sendDate",      calcSendDate(deductDate, effectiveDeductType));

            String insertSql = """
                INSERT INTO cms_billing (
                    spjangcd, billing_ym, billing_seq,
                    member_id, member_name, bank_code, bank_account, account_holder,
                    billing_amount, deduct_day, deduct_date, send_date,
                    deduct_type, status, _creater_id, _created, _modifier_id, _modified
                ) VALUES (
                    :spjangcd, :billingYm, :billingSeq,
                    :memberId, :memberName, :bankCode, :bankAccount, :accountHolder,
                    :billingAmount, :deductDay, :deductDate, :sendDate,
                    :deductType, 'PENDING', :userId, NOW(), :userId, NOW()
                )
                """;
            sqlRunner.execute(insertSql, ip);
            count++;
        }

        Map<String, Object> result = new HashMap<>();
        result.put("count", count);
        result.put("skippedCount", skippedCount);
        return result;
    }

    /** 청구 취소 (PENDING → CANCEL) */
    public int cancelBilling(List<Long> ids, String userId) {
        String spjangcd = TenantContext.get();
        var param = new org.springframework.jdbc.core.namedparam.MapSqlParameterSource();
        param.addValue("ids", ids);
        param.addValue("spjangcd", spjangcd);
        param.addValue("userId", userId);

        String sql = """
                UPDATE cms_billing SET
                    status       = 'CANCEL',
                    _modifier_id = :userId,
                    _modified    = NOW()
                WHERE id IN (:ids)
                  AND spjangcd = :spjangcd
                  AND status   = 'PENDING'
                """;
        return sqlRunner.execute(sql, param);
    }

    /** 수납결과 조회 (billing_ym 필수, result_date/status/member_name/deduct_type 선택) */
    public Map<String, Object> getBillingResultList(String billingYm, String deductDateFrom, String deductDateTo,
                                                    String resultDate, String status,
                                                    String memberName, String deductType, int page, int size) {
        String spjangcd = TenantContext.get();
        var param = new org.springframework.jdbc.core.namedparam.MapSqlParameterSource();
        param.addValue("spjangcd", spjangcd);
        param.addValue("deductType", deductType != null ? deductType : "EB");

        String baseWhere =
                "  FROM cms_billing b" +
                        "  LEFT JOIN cms_bank_code bc ON bc.bank_code = b.bank_code" +
                        "  LEFT JOIN cms_member m ON m.id = b.member_id" +
                        "  WHERE b.spjangcd = :spjangcd" +
                        "    AND b.deduct_type = :deductType";

        String filters = "";
        // 출금일자(deduct_date) 범위 필터 — 신규 기본 조회 방식
        if (StringUtils.hasText(deductDateFrom) && StringUtils.hasText(deductDateTo)) {
            filters += " AND b.deduct_date BETWEEN :ddFrom AND :ddTo";
            param.addValue("ddFrom", deductDateFrom);
            param.addValue("ddTo",   deductDateTo);
        } else if (StringUtils.hasText(deductDateFrom)) {
            filters += " AND b.deduct_date >= :ddFrom";
            param.addValue("ddFrom", deductDateFrom);
        } else if (StringUtils.hasText(deductDateTo)) {
            filters += " AND b.deduct_date <= :ddTo";
            param.addValue("ddTo", deductDateTo);
        } else if (StringUtils.hasText(billingYm)) {
            // 하위호환: 범위가 없고 청구년월만 오면 기존처럼 월 단위로 조회
            filters += " AND LEFT(b.deduct_date, 6) = :billingYm";
            param.addValue("billingYm", billingYm);
        }
        if (StringUtils.hasText(resultDate)) {
            filters += " AND (b.result_date = :resultDate OR (b.status = 'FAIL' AND b.deduct_date = :resultDate))";
            param.addValue("resultDate", resultDate);
        }
        if (StringUtils.hasText(status)) {
            filters += " AND b.status = :status";
            param.addValue("status", status);
        } else {
            filters += " AND b.status IN ('SUCCESS', 'FAIL')";
        }
        if (StringUtils.hasText(memberName)) {
            filters += " AND b.member_name LIKE '%' || :memberName || '%'";
            param.addValue("memberName", memberName);
        }

        Map<String, Object> aggRow = sqlRunner.getRow(/* skip_tenant_check */
                "SELECT COUNT(*) AS cnt," +
                        "       COALESCE(SUM(b.billing_amount),0) AS total_amount," +
                        "       COALESCE(SUM(CASE WHEN b.status='SUCCESS' THEN b.fee_request+b.fee_success" +
                        "                         WHEN b.status='FAIL' AND COALESCE(b.is_recharge,'N') = 'Y' THEN 0" +
                        "                         WHEN b.status='FAIL'    THEN b.fee_request ELSE 0 END),0) AS total_fee," +
                        "       COUNT(CASE WHEN b.status='SUCCESS' THEN 1 END) AS success_count," +
                        "       COUNT(CASE WHEN b.status='FAIL'    THEN 1 END) AS fail_count," +
                        "       COALESCE(SUM(CASE WHEN b.status='SUCCESS' THEN b.billing_amount ELSE 0 END),0) AS success_billing_amount," +
                        "       COALESCE(SUM(CASE WHEN b.status='FAIL'    THEN b.billing_amount ELSE 0 END),0) AS fail_amount," +
                        "       COALESCE(SUM(CASE WHEN b.status='SUCCESS'" +
                        "                         THEN b.billing_amount-(b.fee_request+b.fee_success) ELSE 0 END),0) AS success_deposit_amount" +
                        baseWhere + filters, param);
        long totalCount  = aggRow != null ? ((Number) aggRow.get("cnt")).longValue()          : 0L;
        long totalAmount = aggRow != null ? ((Number) aggRow.get("total_amount")).longValue() : 0L;
        long totalFee    = aggRow != null ? ((Number) aggRow.get("total_fee")).longValue()    : 0L;
        long successCount          = aggRow != null ? ((Number) aggRow.get("success_count")).longValue()          : 0L;
        long failCount             = aggRow != null ? ((Number) aggRow.get("fail_count")).longValue()             : 0L;
        long successBillingAmount  = aggRow != null ? ((Number) aggRow.get("success_billing_amount")).longValue() : 0L;
        long failAmount            = aggRow != null ? ((Number) aggRow.get("fail_amount")).longValue()            : 0L;
        long successDepositAmount  = aggRow != null ? ((Number) aggRow.get("success_deposit_amount")).longValue() : 0L;

        String dataSql =
                "SELECT b.id, b.billing_seq, b.member_name, m.id_number, m.biz_no, m.resident_no," +
                        "       b.bank_code, bc.bank_name, b.bank_account, b.billing_amount," +
                        "       b.deduct_date, b.status, b.result_code, b.result_msg, b.result_date," +
                        "       b.memo," +
                        "       b.fee_request, b.fee_success," +
                        "       CASE WHEN b.status='SUCCESS' THEN b.fee_request+b.fee_success" +
                        "            WHEN b.status='FAIL' AND COALESCE(b.is_recharge,'N') = 'Y' THEN 0" +
                        "            WHEN b.status='FAIL'    THEN b.fee_request ELSE 0 END AS fee_total," +
                        "       CASE WHEN b.status='SUCCESS'" +
                        "            THEN b.billing_amount - (COALESCE(b.fee_request,0) + COALESCE(b.fee_success,0))" +
                        "            WHEN b.status='FAIL' AND COALESCE(b.is_recharge,'N') = 'Y' THEN NULL" +
                        "            WHEN b.status='FAIL' THEN -COALESCE(b.fee_request,0)" +
                        "            ELSE NULL END AS deposit_amount," +
                        "       COALESCE(b.is_recharge,'N') AS is_recharge," +
                        "       CASE WHEN EXISTS (SELECT 1 FROM cms_billing rb WHERE rb.spjangcd=b.spjangcd" +
                        "              AND rb.id > b.id AND rb.status <> 'CANCEL'" +
                        "              AND ( (b.erp_mis_key IS NOT NULL AND rb.erp_mis_key = b.erp_mis_key)" +
                        "                 OR (b.erp_mis_key IS NULL AND rb.member_id=b.member_id" +
                        "                     AND rb.memo LIKE b.deduct_date || ' 불능 / 재청구%'" +
                        "                     AND rb.deduct_date > b.deduct_date) )" +
                        "              ) THEN 'Y' ELSE 'N' END AS recharged_yn" +
                        baseWhere + filters + " ORDER BY b.deduct_date DESC, b.billing_seq LIMIT :pgSize OFFSET :pgOffset";

        param.addValue("pgSize",   size);
        param.addValue("pgOffset", (long) page * size);
        List<Map<String, Object>> rows = sqlRunner.getRows(dataSql, param);

        var result = new java.util.HashMap<String, Object>();
        result.put("data", rows);
        result.put("totalCount",  totalCount);
        result.put("totalAmount", totalAmount);
        result.put("totalFee",    totalFee);
        // ⭐ 전체(검색조건 전체) 기준 성공/실패 집계 — 상단 요약 카드용
        result.put("successCount",        successCount);
        result.put("failCount",           failCount);
        result.put("successAmount",       successDepositAmount);   // 성공 입금금액(수수료 차감)
        result.put("failAmount",          failAmount);             // 실패 청구금액
        result.put("successBillingAmount", successBillingAmount);  // 수납률 분자용(성공 청구금액)
        return result;
    }

    /** 불능 건 재청구 — FAIL 상태 건을 납부자 현재 정보 기준으로 새 PENDING 생성 */
    @Transactional
    // 778행 시그니처 변경 — deductType 파라미터 추가
    public Map<String, Object> rechargeBilling(List<Long> ids, List<String> deductDates,
                                               List<String> deductTypes, String userId) {
        String spjangcd = TenantContext.get();
        int count = 0;

        for (int i = 0; i < ids.size(); i++) {
            Long id = ids.get(i);
            String newDeductDate = deductDates.size() > i ? deductDates.get(i) : null;
            // 건별 EB/EC 구분 (없으면 원본 타입 상속)
            String newDeductType = (deductTypes != null && deductTypes.size() > i)
                    ? deductTypes.get(i) : null;
            var pOrig = new org.springframework.jdbc.core.namedparam.MapSqlParameterSource();
            pOrig.addValue("id", id);
            pOrig.addValue("spjangcd", spjangcd);

            Map<String, Object> orig = sqlRunner.getRow("""
                SELECT billing_ym, member_id, member_name,
                       bank_code, bank_account, account_holder,
                       billing_amount, deduct_day, deduct_date, result_code, deduct_type,
                       erp_mis_key
                FROM cms_billing
                WHERE id = :id AND spjangcd = :spjangcd AND status IN ('FAIL', 'ERROR')
                """, pOrig);
            if (orig == null) continue;

            String billingYm     = (String) orig.get("billing_ym");
            Object memberIdObj   = orig.get("member_id");
            String memberName    = (String) orig.get("member_name");
            String bankCode      = (String) orig.get("bank_code");
            String bankAccount   = (String) orig.get("bank_account");
            String accountHolder = (String) orig.get("account_holder");
            Object billingAmount = orig.get("billing_amount");
            String origDeductType = (String) orig.get("deduct_type");
            String deductType     = StringUtils.hasText(newDeductType) ? newDeductType
                    : (origDeductType != null ? origDeductType : "EB");
            String misKey         = (String) orig.get("erp_mis_key");
            String deductDay     = (String) orig.get("deduct_day");
            String deductDate    = (String) orig.get("deduct_date");
            String origDeductDate = deductDate;
            String resultCode    = (String) orig.get("result_code");

            // 납부자 현재 정보로 은행/계좌/금액 갱신
            if (memberIdObj != null) {
                var pMember = new org.springframework.jdbc.core.namedparam.MapSqlParameterSource();
                pMember.addValue("id", ((Number) memberIdObj).longValue());
                pMember.addValue("spjangcd", spjangcd);
                Map<String, Object> member = sqlRunner.getRow("""
                    SELECT bank_code, bank_account, account_holder, deduct_amount, deduct_day
                    FROM cms_member WHERE id = :id AND spjangcd = :spjangcd
                    """, pMember);
                if (member != null) {
                    bankCode      = (String) member.get("bank_code");
                    bankAccount   = (String) member.get("bank_account");
                    accountHolder = (String) member.get("account_holder");
//                    if (member.get("deduct_amount") != null) billingAmount = member.get("deduct_amount");
//                    if (member.get("deduct_day")    != null) deductDay     = (String) member.get("deduct_day");
                }
            }

            // deduct_date가 오늘 이전이면 오늘(EC) 또는 내일(EB)로 변경
            String todayStr    = java.time.LocalDate.now().format(java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd"));
            String tomorrowStr = java.time.LocalDate.now().plusDays(1).format(java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd"));
            if (StringUtils.hasText(newDeductDate)) {
                deductDate = newDeductDate;
            } else if (deductDate != null && deductDate.compareTo(todayStr) < 0) {
                String rawDate = "EB".equals(deductType) ? tomorrowStr : todayStr;
                deductDate = cmsHolidayService.getNextBusinessDay(rawDate);
            }

            // 재청구 청구년월 = 실제 출금월(deduct_date 기준). CMS는 회계귀속이 아니라
            // 출금 실행월로 관리하므로, 원본 미수월이 아닌 출금월로 잡아 해당 월 화면·전송에 노출되게 함.
            // 원본 미수와의 연결은 erp_mis_key로 유지됨.
            if (deductDate != null && deductDate.length() >= 6) {
                billingYm = deductDate.substring(0, 6);
            }

            String memo = origDeductDate + " 불능 / 재청구";
            String billingSeq = generateBillingSeq(spjangcd, billingYm);

            var pIns = new org.springframework.jdbc.core.namedparam.MapSqlParameterSource();
            pIns.addValue("spjangcd",      spjangcd);
            pIns.addValue("billingYm",     billingYm);
            pIns.addValue("billingSeq",    billingSeq);
            pIns.addValue("memberId",      memberIdObj != null ? ((Number) memberIdObj).longValue() : null);
            pIns.addValue("memberName",    memberName);
            pIns.addValue("bankCode",      bankCode);
            pIns.addValue("bankAccount",   bankAccount);
            pIns.addValue("accountHolder", accountHolder);
            pIns.addValue("billingAmount", billingAmount);
            pIns.addValue("deductDay",     deductDay);
            pIns.addValue("deductDate",    deductDate);
            pIns.addValue("deductType",    deductType != null ? deductType : "EB");
            pIns.addValue("memo",          memo);
            pIns.addValue("userId",        userId);
            // 재청구 출금신청일 = 생성일(오늘). 출금일 역산이 아니라 만든 날로 신청.
            String todaySendDate = java.time.LocalDate.now()
                    .format(java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd"));
            pIns.addValue("sendDate", todaySendDate);
            pIns.addValue("erpMisKey", misKey);
            // ★ 재청구 건 표시. 정기/수동 청구생성의 중복 판정에서 제외되어야 한다.
            //   (같은 출금일에 재청구가 먼저 있으면 그 달 정기분이 스킵되어 조용히 누락됨)
            pIns.addValue("isRecharge", "Y");

            sqlRunner.execute("""
                INSERT INTO cms_billing (
                    spjangcd, billing_ym, billing_seq,
                    member_id, member_name, bank_code, bank_account, account_holder,
                    billing_amount, deduct_day, deduct_date, send_date,
                    deduct_type, status, memo, erp_mis_key, is_recharge,
                    _creater_id, _created, _modifier_id, _modified
                ) VALUES (
                    :spjangcd, :billingYm, :billingSeq,
                    :memberId, :memberName, :bankCode, :bankAccount, :accountHolder,
                    :billingAmount, :deductDay, :deductDate, :sendDate,
                    :deductType, 'PENDING', :memo, :erpMisKey, :isRecharge,
                    :userId, NOW(), :userId, NOW()
                )
                """, pIns);
            count++;
        }

        Map<String, Object> result = new HashMap<>();
        result.put("count", count);
        return result;
    }

    /**
     * EB파일 전송 후 PENDING → REQUESTED 배치 전환 (스케줄러 전용 — skip_tenant_check)
     * billingIds 전체를 단일 UPDATE로 처리
     */
    // REQUESTED 전환 시 (재시도 성공)
    public int updateStatusToRequested(List<Long> billingIds, Long fileId, int feeRequest) {
        if (billingIds == null || billingIds.isEmpty()) return 0;
        var param = new MapSqlParameterSource();
        param.addValue("ids", billingIds);
        param.addValue("fileId", fileId);
        param.addValue("feeRequest", feeRequest);
        return sqlRunner.execute(/* skip_tenant_check */
                """
                UPDATE cms_billing
                SET    status     = 'REQUESTED',
                       file_id    = :fileId,
                       result_msg = NULL,
                       _modified  = NOW(),
                       fee_request = fee_request + :feeRequest
                WHERE  id IN (:ids)
                  AND  status IN ('PENDING', 'ERROR')
                """, param);
    }

    // ─── 내부 헬퍼 ───────────────────────────────────────────────────────────

    /** billing_seq 채번: 해당 billing_ym의 다음 순번 반환 */
    private int getNextBillingSeqNo(String spjangcd, String billingYm) {
        var param = new org.springframework.jdbc.core.namedparam.MapSqlParameterSource();
        param.addValue("spjangcd", spjangcd);
        param.addValue("billingYm", billingYm);

        String sql = """
                SELECT COALESCE(MAX(CAST(SPLIT_PART(billing_seq, '-', 2) AS INTEGER)), 0) AS max_seq
                FROM cms_billing
                WHERE spjangcd = :spjangcd AND billing_ym = :billingYm
                """;
        Map<String, Object> row = sqlRunner.getRow(sql, param);
        return row != null ? ((Number) row.get("max_seq")).intValue() + 1 : 1;
    }

    /** 수납내역 조회 (페이징, 화면용) */
    public Map<String, Object> getBillingHistoryList(
            String startDate, String endDate, String billingType,
            String status, String memberName, int page, int size) {

        String spjangcd = TenantContext.get();
        var param = new org.springframework.jdbc.core.namedparam.MapSqlParameterSource();
        param.addValue("spjangcd", spjangcd);
        param.addValue("startDate", startDate);
        param.addValue("endDate",   endDate);

        String baseWhere =
                "  FROM cms_billing b" +
                        "  LEFT JOIN cms_bank_code bc ON bc.bank_code = b.bank_code" +
                        "  LEFT JOIN cms_member m ON m.id = b.member_id" +
                        "  WHERE b.spjangcd = :spjangcd" +
                        "    AND b.deduct_date BETWEEN :startDate AND :endDate";

        String filters = "";
        String effectiveStatus = StringUtils.hasText(status) ? status : "SUCCESS,FAIL";
        if (effectiveStatus.contains(",")) {
            param.addValue("statusList", Arrays.asList(effectiveStatus.split(",")));
            filters += " AND b.status IN (:statusList)";
        } else {
            param.addValue("status", effectiveStatus);
            filters += " AND b.status = :status";
        }
        if (StringUtils.hasText(billingType)) {
            filters += " AND b.deduct_type = :billingType";
            param.addValue("billingType", billingType);
        }
        if (StringUtils.hasText(memberName)) {
            filters += " AND b.member_name LIKE '%' || :memberName || '%'";
            param.addValue("memberName", memberName);
        }

        Map<String, Object> aggRow = sqlRunner.getRow(/* skip_tenant_check */
                "SELECT COUNT(*) AS cnt," +
                        "       COALESCE(SUM(b.billing_amount),0) AS total_amount," +
                        "       COALESCE(SUM(CASE WHEN b.status='SUCCESS' THEN b.fee_request+b.fee_success" +
                        "                         WHEN b.status='FAIL' AND COALESCE(b.is_recharge,'N') = 'Y' THEN 0" +
                        "                         WHEN b.status='FAIL'    THEN b.fee_request ELSE 0 END),0) AS total_fee," +
                        "       COUNT(CASE WHEN b.status='SUCCESS' THEN 1 END) AS success_count," +
                        "       COUNT(CASE WHEN b.status='FAIL'    THEN 1 END) AS fail_count," +
                        "       COALESCE(SUM(CASE WHEN b.status='SUCCESS' THEN b.billing_amount ELSE 0 END),0) AS success_billing_amount," +
                        "       COALESCE(SUM(CASE WHEN b.status='FAIL'    THEN b.billing_amount ELSE 0 END),0) AS fail_amount," +
                        "       COALESCE(SUM(CASE WHEN b.status='SUCCESS'" +
                        "                         THEN b.billing_amount-(b.fee_request+b.fee_success) ELSE 0 END),0) AS success_deposit_amount" +
                        baseWhere + filters, param);
        long totalCount  = aggRow != null ? ((Number) aggRow.get("cnt")).longValue()          : 0L;
        long totalAmount = aggRow != null ? ((Number) aggRow.get("total_amount")).longValue() : 0L;
        long totalFee    = aggRow != null ? ((Number) aggRow.get("total_fee")).longValue()    : 0L;
        long successCount          = aggRow != null ? ((Number) aggRow.get("success_count")).longValue()          : 0L;
        long failCount             = aggRow != null ? ((Number) aggRow.get("fail_count")).longValue()             : 0L;
        long successBillingAmount  = aggRow != null ? ((Number) aggRow.get("success_billing_amount")).longValue() : 0L;
        long failAmount            = aggRow != null ? ((Number) aggRow.get("fail_amount")).longValue()            : 0L;
        long successDepositAmount  = aggRow != null ? ((Number) aggRow.get("success_deposit_amount")).longValue() : 0L;

        String dataSql =
                "SELECT b.id, b.billing_seq, b.deduct_type AS billing_type, b.member_name," +
                        "       m.id_number, m.biz_no, m.resident_no," +
                        "       b.bank_code, bc.bank_name, b.bank_account, b.billing_amount, b.deduct_date," +
                        "       b.status, b.result_code, b.result_msg, b.result_date," +
                        "       CASE WHEN EXISTS (SELECT 1 FROM cms_billing rb WHERE rb.spjangcd=b.spjangcd" +
                        "              AND rb.id > b.id AND rb.status <> 'CANCEL'" +
                        "              AND ( (b.erp_mis_key IS NOT NULL AND rb.erp_mis_key = b.erp_mis_key)" +
                        "                 OR (b.erp_mis_key IS NULL AND rb.member_id=b.member_id" +
                        "                     AND rb.memo LIKE b.deduct_date || ' 불능 / 재청구%'" +
                        "                     AND rb.deduct_date > b.deduct_date) )" +
                        "              ) THEN 'Y' ELSE 'N' END AS recharged_yn," +
                        "       CASE WHEN b.status='SUCCESS' THEN b.fee_request+b.fee_success" +
                        "            WHEN b.status='FAIL' AND COALESCE(b.is_recharge,'N') = 'Y' THEN 0" +
                        "            WHEN b.status='FAIL'    THEN b.fee_request ELSE 0 END AS fee_total," +
                        "       CASE WHEN b.status='SUCCESS'" +
                        "            THEN b.billing_amount - (COALESCE(b.fee_request,0) + COALESCE(b.fee_success,0))" +
                        "            WHEN b.status='FAIL' AND COALESCE(b.is_recharge,'N') = 'Y' THEN NULL" +
                        "            WHEN b.status='FAIL' THEN -COALESCE(b.fee_request,0)" +
                        "            ELSE NULL END AS deposit_amount," +
                        "       COALESCE(b.is_recharge,'N') AS is_recharge" +
                        baseWhere + filters +
                        " ORDER BY b.deduct_date DESC, b.billing_seq LIMIT :pgSize OFFSET :pgOffset";

        param.addValue("pgSize",   size);
        param.addValue("pgOffset", (long) page * size);
        List<Map<String, Object>> rows = sqlRunner.getRows(dataSql, param);

        var result = new java.util.HashMap<String, Object>();
        result.put("data", rows);
        result.put("totalCount",  totalCount);
        result.put("totalAmount", totalAmount);
        result.put("totalFee",    totalFee);
        // ⭐ 전체(검색조건 전체) 기준 성공/실패 집계 — 상단 요약 카드용
        result.put("successCount",        successCount);
        result.put("failCount",           failCount);
        result.put("successAmount",       successDepositAmount);   // 성공 입금금액(수수료 차감)
        result.put("failAmount",          failAmount);             // 실패 청구금액
        result.put("successBillingAmount", successBillingAmount);  // 수납률 분자용(성공 청구금액)
        return result;
    }

    // 2️⃣ 재청구용 조회 (FAIL, ERROR 포함)
    public List<Map<String, Object>> getBillingHistoryForRecharge(
            String startDate, String endDate, String billingType) {

        return getBillingHistoryListInternal(
                startDate, endDate, billingType, "FAIL,ERROR", null,
                true, null  // ✅ rechargeFilter=true, 모든 상태 허용
        );
    }

    // 3️⃣ 운영용 조회 (모든 상태 포함)
    public List<Map<String, Object>> getBillingHistoryForAdmin(
            String startDate, String endDate, String billingType,
            String status, String memberName) {

        return getBillingHistoryListInternal(
                startDate, endDate, billingType, status, memberName,
                false, null  // ✅ 필터링 안 함
        );
    }

    // 4️⃣ 공통 로직
    private List<Map<String, Object>> getBillingHistoryListInternal(
            String startDate, String endDate, String billingType, String status,
            String memberName, boolean rechargeFilter, String defaultStatus) {

        String spjangcd = TenantContext.get();
        var param = new org.springframework.jdbc.core.namedparam.MapSqlParameterSource();
        param.addValue("spjangcd", spjangcd);
        param.addValue("startDate", startDate);
        param.addValue("endDate", endDate);

        String sql = """
        SELECT b.id, b.billing_seq, b.deduct_type AS billing_type,
               b.member_name, b.bank_code, bc.bank_name,
               b.bank_account, b.billing_amount, b.deduct_date,
               b.status, b.result_code, b.result_msg, b.result_date,
               CASE WHEN EXISTS (
                  SELECT 1 FROM cms_billing rb
                  WHERE rb.spjangcd = b.spjangcd
                    AND rb.id > b.id
                    AND rb.status <> 'CANCEL'
                    AND ( (b.erp_mis_key IS NOT NULL AND rb.erp_mis_key = b.erp_mis_key)
                       OR (b.erp_mis_key IS NULL AND rb.member_id = b.member_id
                           AND rb.memo LIKE b.deduct_date || ' 불능 / 재청구%'
                           AND rb.deduct_date > b.deduct_date) )
              ) THEN 'Y' ELSE 'N' END AS recharged_yn,
              CASE
                 WHEN b.status = 'SUCCESS' THEN b.fee_request + b.fee_success
                 WHEN b.status = 'FAIL'    THEN b.fee_request
                 ELSE 0
               END AS fee_total
        FROM cms_billing b
        LEFT JOIN cms_bank_code bc ON bc.bank_code = b.bank_code
        WHERE b.spjangcd = :spjangcd
          AND b.deduct_date BETWEEN :startDate AND :endDate
        """;

        // ✅ 기본 상태값 적용
        String effectiveStatus = StringUtils.hasText(status) ? status : defaultStatus;

        if (StringUtils.hasText(effectiveStatus)) {
            if (effectiveStatus.contains(",")) {
                List<String> statusList = Arrays.asList(effectiveStatus.split(","));
                sql += " AND b.status IN (:statusList)";
                param.addValue("statusList", statusList);
            } else {
                sql += " AND b.status = :status";
                param.addValue("status", effectiveStatus);
            }
        }

        if (rechargeFilter) {
            // 재청구 목록은 "재청구 체인의 마지막 건" 하나만 보여준다.
            //
            // 이전에는 후속 건 조건이 status NOT IN ('CANCEL','FAIL','ERROR') 였다.
            // 그래서 재청구가 또 불능나면(FAIL) 후속 건으로 인정되지 않아 원본이 목록에
            // 되살아났고, 같은 건이 원본 + 재청구 두 줄로 중복 노출됐다.
            //   예) 9/5 청구 FAIL → 9/7 재청구 FAIL → 9/9 목록에 9/5, 9/7 둘 다 표시
            //
            // 재청구 행이 만들어졌다는 사실 자체로 원본을 제외해야 하므로 FAIL/ERROR를 뺐다.
            // CANCEL만 남긴 이유: 재청구를 만들었다가 취소했다면 원본이 다시 떠야 한다.
            sql += """
                  AND NOT EXISTS (
                      SELECT 1 FROM cms_billing rb
                      WHERE rb.spjangcd  = b.spjangcd
                        AND rb.id > b.id
                        AND rb.status <> 'CANCEL'
                        AND ( (b.erp_mis_key IS NOT NULL AND rb.erp_mis_key = b.erp_mis_key)
                           OR (b.erp_mis_key IS NULL AND rb.member_id = b.member_id
                               AND rb.memo LIKE b.deduct_date || ' 불능 / 재청구%'
                               AND rb.deduct_date > b.deduct_date) )
                  )
                """;
        }

        if (StringUtils.hasText(billingType)) {
            sql += " AND b.deduct_type = :billingType";
            param.addValue("billingType", billingType);
        }

        if (StringUtils.hasText(memberName)) {
            sql += " AND b.member_name LIKE '%' || :memberName || '%'";
            param.addValue("memberName", memberName);
        }

        sql += " ORDER BY b.deduct_date DESC, b.billing_seq";
        return sqlRunner.getRows(sql, param);
    }

    // SFTP 실패 시
    public int updateStatusToError(List<Long> billingIds, String errorMsg) {
        if (billingIds == null || billingIds.isEmpty()) return 0;
        var param = new MapSqlParameterSource();
        param.addValue("ids", billingIds);
        param.addValue("errorMsg", errorMsg);
        return sqlRunner.execute(/* skip_tenant_check */
                """
                UPDATE cms_billing
                    SET status = 'ERROR', result_msg = :errorMsg, _modified = NOW()
                    WHERE id IN (:ids)
                      AND status IN ('PENDING', 'REQUESTED')
                """, param);
    }


    public List<Map<String, Object>> getSendableDates(String billingYm, String deductType) {
        String spjangcd = TenantContext.get();
        String todayStr = LocalDate.now().format(DateTimeFormatter.ofPattern("yyyyMMdd"));
        var param = new MapSqlParameterSource();
        param.addValue("spjangcd",   spjangcd);
        param.addValue("billingYm",  billingYm);
        param.addValue("today",      todayStr);
        param.addValue("deductType", deductType != null ? deductType : "EB");

        return sqlRunner.getRows("""
        SELECT b.deduct_date,
               MAX(b.send_date)            AS send_date,
               COUNT(*)                    AS count,
               COALESCE(SUM(b.billing_amount), 0) AS total_amount
        FROM cms_billing b
        WHERE b.spjangcd    = :spjangcd
          AND b.deduct_date >= :today  -- 월 구분 없이 오늘 이후 출금건 전체 (월말 재청구가 다음달 출금이어도 표시)
          AND b.deduct_type = :deductType
          AND b.status      = 'PENDING'
          AND b.send_date  IS NOT NULL
        GROUP BY b.deduct_date  -- 출금일 기준 (파일도 출금일 단위로 생성됨)
        ORDER BY b.deduct_date
        """, param);
    }

    /**
     * ERP(TB_DA023 미수원장) 미수금 후보를 조회해서 cms_member와 매칭한 목록을 리턴한다. (INSERT 안 함)
     * 모달에서 사용자가 선택할 목록을 만드는 용도.
     * 각 행 status: OK(생성 가능) / DUP(이미 청구됨) / NOT_AGREED(미인증)
     *              / NO_SITE_MEMBER(현장 CMS 납부자 미등록) / ACCOUNT_DIFF(ERP 출금계좌와 납부자 계좌 불일치)
     * ※ cms_member 미등록 건(구 NO_MEMBER)은 목록에서 제외한다.
     */
    // ══════════════════════════════════════════════════════════════════
    //  ERP 청구 오매칭 점검 (읽기 전용)
    //   이미 만들어진 ERP 청구(erp_mis_key 있음)를 ERP 미수원장과 다시 대조해서,
    //   청구에 들어간 계좌가 'ERP가 그 미수를 빼려는 계좌'와 다른 건을 뽑는다.
    //    · 현장이 CMS 사용(E101.cmsflag=1) → 현장 계좌
    //    · 아니면                         → 거래처 계좌(XCLIENT.accnum)
    //   DB 를 바꾸지 않는다. 사업장별 ERP 접속정보(tb_xa012_erp)로 각각 조회한다.
    // ══════════════════════════════════════════════════════════════════
    public List<Map<String, Object>> auditErpMismatch(String fromDate, String onlySpjangcd) {
        String from = StringUtils.hasText(fromDate) ? fromDate.replace("-", "") : "20260101";

        List<Map<String, Object>> erps = sqlRunner.getRows(/* skip_tenant_check */
                "SELECT spjangcd, host, port, db_name, username, password, custcd FROM tb_xa012_erp"
                        + (StringUtils.hasText(onlySpjangcd) ? " WHERE spjangcd = :sp" : "")
                        + " ORDER BY spjangcd",
                new MapSqlParameterSource("sp", onlySpjangcd));

        try { Class.forName("com.microsoft.sqlserver.jdbc.SQLServerDriver"); }
        catch (ClassNotFoundException e) { throw new IllegalStateException("MSSQL 드라이버 없음"); }

        List<Map<String, Object>> out = new ArrayList<>();
        for (Map<String, Object> erp : erps) {
            String sp     = str(erp.get("spjangcd"));
            String custcd = str(erp.get("custcd"));

            List<Map<String, Object>> bills = sqlRunner.getRows(/* skip_tenant_check */
                    """
                    SELECT b.id, b.erp_mis_key, b.member_id, b.member_name, m.member_no,
                           m.actcd AS m_actcd, m.cltcd AS m_cltcd,
                           b.bank_code, b.bank_account, b.billing_amount,
                           b.deduct_date, b.status
                    FROM cms_billing b
                    LEFT JOIN cms_member m ON m.id = b.member_id
                    WHERE b.spjangcd = :sp
                      AND b.erp_mis_key IS NOT NULL
                      AND b.deduct_date >= :from
                    ORDER BY b.erp_mis_key, b.id
                    """,
                    new MapSqlParameterSource("sp", sp).addValue("from", from));
            if (bills.isEmpty()) continue;

            // 청구에 쓰인 미수의 최소 일자부터 ERP 미수를 한 번에 읽는다
            String misFrom = bills.stream().map(b -> str(b.get("erp_mis_key")))
                    .filter(k -> k.length() >= 8).map(k -> k.substring(0, 8))
                    .min(String::compareTo).orElse(from);

            Map<String, Map<String, Object>> erpByKey = new HashMap<>();
            Map<String, List<String>> erpCltByRaw = new HashMap<>();   // 미수키 → 그 키를 가진 거래처들
            String dbUrl = String.format("jdbc:sqlserver://%s:%s;databaseName=%s;encrypt=false",
                    str(erp.get("host")), str(erp.get("port")), str(erp.get("db_name")));
            try (java.sql.Connection conn = java.sql.DriverManager.getConnection(
                    dbUrl, str(erp.get("username")), str(erp.get("password")));
                 java.sql.PreparedStatement ps = conn.prepareStatement(
                         """
                         SELECT A.misdate, A.misnum, A.cltcd, A.actcd,
                                C.cltnm, F.actnm,
                                CASE WHEN EXISTS (SELECT 1 FROM TB_E101 e3 WITH(NOLOCK)
                                                   WHERE e3.custcd = A.custcd AND e3.spjangcd = A.spjangcd
                                                     AND e3.actcd = A.actcd AND e3.cmsflag = 1
                                                     AND e3.stdate <= A.misdate AND ISNULL(NULLIF(e3.enddate,''),'99991231') >= A.misdate
                                                     AND ISNULL(e3.contg,'') <> '04')
                                     THEN 1 ELSE 0 END AS site_cms,
                                E.accnum AS site_accnum,
                                C.accnum AS clt_accnum
                         FROM TB_DA023 A WITH(NOLOCK)
                         LEFT JOIN TB_XCLIENT C WITH(NOLOCK) ON C.custcd = A.custcd AND C.cltcd = A.cltcd
                         LEFT JOIN TB_E601 F WITH(NOLOCK)    ON F.custcd = A.custcd AND F.actcd = A.actcd
                         OUTER APPLY (
                             SELECT TOP 1 e.accnum FROM TB_E101 e WITH(NOLOCK)
                             WHERE e.custcd = A.custcd AND e.spjangcd = A.spjangcd AND e.actcd = A.actcd
                               AND e.contg <> '04'
                               AND NULLIF(LTRIM(RTRIM(e.accnum)),'') IS NOT NULL
                             ORDER BY e.stdate DESC
                         ) E
                         WHERE A.custcd = ? AND A.misdate >= ?
                         """)) {
                ps.setString(1, custcd);
                ps.setString(2, misFrom);
                try (java.sql.ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        Map<String, Object> e = new HashMap<>();
                        boolean siteCms = rs.getInt("site_cms") == 1;
                        e.put("cltcd", str(rs.getString("cltcd")));
                        e.put("actcd", str(rs.getString("actcd")));
                        e.put("cltnm", str(rs.getString("cltnm")));
                        e.put("actnm", str(rs.getString("actnm")));
                        e.put("site_cms", siteCms);
                        String siteAcc = digits(rs.getString("site_accnum"));
                        e.put("erp_accnum", (siteCms || StringUtils.hasText(siteAcc))
                                ? siteAcc : digits(rs.getString("clt_accnum")));
                        // 미수번호는 거래처별 → 키에 cltcd 포함
                        String rawKey = str(rs.getString("misdate")) + str(rs.getString("misnum"));
                        erpByKey.put(rawKey + "|" + str(rs.getString("cltcd")), e);
                        erpCltByRaw.computeIfAbsent(rawKey, x -> new ArrayList<>()).add(str(rs.getString("cltcd")));
                    }
                }
            } catch (Exception ex) {
                log.error("[ERP오매칭점검] {} ERP 조회 실패: {}", sp, ex.getMessage());
                Map<String, Object> err = new HashMap<>();
                err.put("spjangcd", sp);
                err.put("kind", "ERP_조회실패");
                err.put("detail", ex.getMessage());
                out.add(err);
                continue;
            }

            for (Map<String, Object> b : bills) {
                String key  = str(b.get("erp_mis_key")) + "|" + str(b.get("m_cltcd"));
                Map<String, Object> e = erpByKey.get(key);
                String kind = null, detail = "";
                String billAcc = digits(str(b.get("bank_account")));

                List<String> otherClts = erpCltByRaw.get(str(b.get("erp_mis_key")));
                if (e == null && otherClts != null) {
                    kind = "오매칭_거래처다름";        // 같은 미수키가 다른 거래처 미수에만 있음
                    detail = "ERP 미수 거래처 " + otherClts + " / 납부자 거래처 " + str(b.get("m_cltcd"));
                } else if (e == null) {
                    kind = "ERP_미수없음";            // 미수가 지워졌거나 키가 안 맞음 — 확인 필요
                } else if (!StringUtils.hasText(str(e.get("erp_accnum")))) {
                    kind = "ERP_계좌없음";
                } else if (!str(e.get("erp_accnum")).equals(billAcc)) {
                    boolean siteCms = Boolean.TRUE.equals(e.get("site_cms"));
                    boolean memberIsSite = StringUtils.hasText(str(b.get("m_actcd")));
                    kind = (siteCms && !memberIsSite) ? "오매칭_현장건이_거래처납부자로" : "계좌불일치";
                    detail = "ERP " + e.get("erp_accnum") + " / 청구 " + billAcc;
                }
                if (kind == null) continue;

                Map<String, Object> row = new HashMap<>(b);
                row.put("spjangcd", sp);
                row.put("kind", kind);
                row.put("detail", detail);
                if (e != null) {
                    row.put("erp_cltcd", e.get("cltcd"));
                    row.put("erp_actcd", e.get("actcd"));
                    row.put("erp_cltnm", e.get("cltnm"));
                    row.put("erp_actnm", e.get("actnm"));
                    row.put("erp_site_cms", e.get("site_cms"));
                    row.put("erp_accnum", e.get("erp_accnum"));
                }
                out.add(row);
            }
            log.info("[ERP오매칭점검] {} 청구 {}건 점검", sp, bills.size());
        }
        return out;
    }

    // ══════════════════════════════════════════════════════════════════
    //  전송 전 경고 (오출금 방지)
    //   EB21/EC21 파일을 만들기 직전에 같은 출금일의 대기 청구를 검사한다.
    //   경고가 있는 건은 담당자가 '확인 승인' 해야 파일에 실린다.
    //   승인하지 않은 건은 파일에서 빠지고 대기(PENDING)로 남는다(스케줄러 포함 모든 경로 공통).
    //
    //   AMOUNT_SPIKE  : 평소 금액(약정금액, 없으면 최근 성공 3회 평균)의 3배 초과
    //   MULTI         : 같은 출금일에 한 납부자에게 2건 이상
    //   ACCOUNT_CHANGED: 청구 계좌 ≠ 현재 납부자 계좌 (생성 후 계좌가 바뀜)
    //   ERP_ACCOUNT   : ERP 청구인데 ERP가 그 미수를 빼려는 계좌와 다름 (오매칭 의심)
    //
    //   승인은 '그때의 경고 내용 + 금액 + 계좌' 서명으로 저장한다.
    //   승인 후 금액·계좌가 바뀌면 서명이 달라져 다시 승인해야 한다.
    //   필요 DDL:
    //     ALTER TABLE cms_billing ADD COLUMN IF NOT EXISTS warn_ack_sig VARCHAR(500);
    //     ALTER TABLE cms_billing ADD COLUMN IF NOT EXISTS warn_ack_by  VARCHAR(50);
    //     ALTER TABLE cms_billing ADD COLUMN IF NOT EXISTS warn_ack_at  TIMESTAMP;
    // ══════════════════════════════════════════════════════════════════
    private static final double SPIKE_RATIO = 3.0;

    /**
     * 계좌변경 신청으로 바뀌기 전 '구계좌' — member_id → 구계좌(숫자만) 집합.
     *  현재 납부자 계좌가 계좌변경 신규행 계좌와 같고(취소 안 된 신청), 그 짝 해지행(pair_id)의 계좌를 모은다.
     *  ERP 가 이 구계좌를 들고 있는 건 'ERP 반영이 늦은 것'이지 오매칭이 아니므로 계좌 경고에서 뺀다.
     *  ERP 는 고객사 원장이라 우리가 고치지 않는다. (정우 태경쉐르빌 2026-12-02)
     */
    private Map<Long, Set<String>> changedOldAccounts(String spjangcd) {
        Map<Long, Set<String>> out = new HashMap<>();
        for (Map<String, Object> r : sqlRunner.getRows(
                """
                SELECT m.id AS member_id,
                       regexp_replace(COALESCE(c.bank_account, ''), '[^0-9]', '', 'g') AS old_acc
                FROM cms_member m
                JOIN cms_account_register n
                  ON n.member_id = m.id AND n.spjangcd = m.spjangcd
                 AND n.apply_type = '1' AND n.change_flag = 'Y'
                 AND COALESCE(n.status, '') <> 'CANCELLED'
                 AND n.pair_id IS NOT NULL
                 AND regexp_replace(COALESCE(n.bank_account, ''), '[^0-9]', '', 'g') <> ''
                 AND regexp_replace(COALESCE(n.bank_account, ''), '[^0-9]', '', 'g')
                   = regexp_replace(COALESCE(m.bank_account, ''), '[^0-9]', '', 'g')
                JOIN cms_account_register c
                  ON c.spjangcd = n.spjangcd AND c.pair_id = n.pair_id AND c.apply_type = '3'
                WHERE m.spjangcd = :spjangcd
                """,
                new MapSqlParameterSource("spjangcd", spjangcd))) {
            String acc = str(r.get("old_acc"));
            if (acc.isEmpty() || r.get("member_id") == null) continue;
            out.computeIfAbsent(((Number) r.get("member_id")).longValue(), k -> new HashSet<>()).add(acc);
        }
        return out;
    }

    /** ERP 계좌가 계좌변경 전 구계좌인지 (ERP 미반영 — 경고 대상 아님) */
    private static boolean isOldAccountOf(Map<Long, Set<String>> oldAccs, Object memberId, String erpAcc) {
        if (memberId == null || erpAcc == null || erpAcc.isEmpty()) return false;
        Set<String> s = oldAccs.get(((Number) memberId).longValue());
        return s != null && s.contains(erpAcc);
    }

    public List<Map<String, Object>> getSendWarnings(String spjangcd, String deductDate, String deductType) {
        String type = "EC".equalsIgnoreCase(deductType) ? "EC" : "EB";
        List<Map<String, Object>> bills = sqlRunner.getRows(/* skip_tenant_check */
                """
                SELECT b.id, b.member_id, b.member_name, b.billing_amount, b.bank_code, b.bank_account,
                       b.erp_mis_key, b.warn_ack_sig, b.warn_ack_by, b.warn_ack_at,
                       m.member_no, m.member_name AS payer_name, m.bank_account AS member_account,
                       m.cltcd AS member_cltcd,
                       m.deduct_amount,
                       (SELECT AVG(x.billing_amount) FROM (
                            SELECT h.billing_amount FROM cms_billing h
                            WHERE h.spjangcd = b.spjangcd AND h.member_id = b.member_id
                              AND h.status = 'SUCCESS' AND h.id <> b.id
                            ORDER BY h.deduct_date DESC LIMIT 3) x) AS recent_avg,
                       COUNT(*) OVER (PARTITION BY b.member_id) AS same_day_cnt
                FROM cms_billing b
                LEFT JOIN cms_member m ON m.id = b.member_id
                WHERE b.spjangcd = :sp AND b.deduct_date = :dd
                  AND b.deduct_type = :tp AND b.status = 'PENDING'
                ORDER BY b.member_id, b.id
                """,
                new MapSqlParameterSource("sp", spjangcd).addValue("dd", deductDate).addValue("tp", type));
        if (bills.isEmpty()) return new ArrayList<>();

        Map<String, Map<String, String>> erpAcc = erpExpectedAccounts(spjangcd, bills);
        Map<Long, Set<String>> oldAccs = changedOldAccounts(spjangcd);

        List<Map<String, Object>> out = new ArrayList<>();
        for (Map<String, Object> b : bills) {
            List<String> codes = new ArrayList<>();
            List<String> texts = new ArrayList<>();
            long amount = b.get("billing_amount") != null ? ((Number) b.get("billing_amount")).longValue() : 0L;

            // 1) 금액 급증
            long ref = 0;
            if (b.get("deduct_amount") != null && ((Number) b.get("deduct_amount")).longValue() > 0) {
                ref = ((Number) b.get("deduct_amount")).longValue();
            } else if (b.get("recent_avg") != null) {
                ref = Math.round(((Number) b.get("recent_avg")).doubleValue());
            }
            if (ref > 0 && amount > ref * SPIKE_RATIO) {
                codes.add("AMOUNT_SPIKE");
                texts.add(String.format("평소 %,d원의 %.1f배", ref, (double) amount / ref));
            }
            // 2) 같은 날 다건
            long cnt = b.get("same_day_cnt") != null ? ((Number) b.get("same_day_cnt")).longValue() : 1;
            if (b.get("member_id") != null && cnt > 1) {
                codes.add("MULTI");
                texts.add("같은 출금일에 이 납부자 " + cnt + "건");
            }
            // 3) 생성 후 납부자 계좌 변경
            String billAcc = digits(str(b.get("bank_account")));
            String memAcc  = digits(str(b.get("member_account")));
            if (StringUtils.hasText(memAcc) && !memAcc.equals(billAcc)) {
                codes.add("ACCOUNT_CHANGED");
                texts.add("납부자 계좌가 바뀜 (현재 " + memAcc + ")");
            }
            // 4) ERP 출금계좌 불일치
            //    미수번호는 거래처별로 매겨져 misdate+misnum이 다른 거래처와 겹칠 수 있다.
            //    같은 키의 미수 중 납부자 거래처(cltcd)와 같은 것을 고르고,
            //    같은 거래처 미수가 아예 없으면 진짜 오매칭으로 본다.
            String key = str(b.get("erp_mis_key"));
            if (StringUtils.hasText(key) && erpAcc.containsKey(key)) {
                Map<String, String> byClt = erpAcc.get(key);
                String memClt = str(b.get("member_cltcd"));
                if (byClt.containsKey(memClt)) {
                    String e = byClt.get(memClt);
                    if (StringUtils.hasText(e) && !e.equals(billAcc)
                            && !isOldAccountOf(oldAccs, b.get("member_id"), e)) {   // ERP 가 계좌변경 전 구계좌면 경고 안 함
                        codes.add("ERP_ACCOUNT");
                        texts.add("ERP 출금계좌 " + e + " 와 다름 (오매칭 의심)");
                    }
                } else {
                    codes.add("ERP_ACCOUNT");
                    texts.add("ERP 미수 거래처(" + String.join(",", byClt.keySet())
                            + ")가 납부자 거래처(" + memClt + ")와 다름 (오매칭 의심)");
                }
            }
            if (codes.isEmpty()) continue;

            String sig = String.join(",", codes) + "|" + amount + "|" + billAcc;
            Map<String, Object> row = new HashMap<>();
            row.put("id", b.get("id"));
            row.put("member_no", b.get("member_no"));
            row.put("member_name", b.get("member_name"));
            row.put("payer_name", b.get("payer_name"));
            row.put("billing_amount", amount);
            row.put("bank_code", b.get("bank_code"));
            row.put("bank_account", billAcc);
            row.put("warn_codes", codes);
            row.put("warn_texts", texts);
            row.put("sig", sig);
            row.put("acked", sig.equals(str(b.get("warn_ack_sig"))));
            row.put("ack_by", b.get("warn_ack_by"));
            row.put("ack_at", b.get("warn_ack_at"));
            out.add(row);
        }
        return out;
    }

    /** 파일에서 뺄 청구 — 경고가 있는데 승인되지 않은 건 */
    public List<Long> findUnackedWarningIds(String spjangcd, String deductDate, String deductType) {
        List<Long> ids = new ArrayList<>();
        for (Map<String, Object> w : getSendWarnings(spjangcd, deductDate, deductType)) {
            if (!Boolean.TRUE.equals(w.get("acked"))) ids.add(((Number) w.get("id")).longValue());
        }
        return ids;
    }

    /** 경고 확인 승인 — 지금 경고 내용 그대로 서명을 저장한다 */
    public int ackSendWarnings(String spjangcd, String deductDate, String deductType,
                               List<Long> ids, String userId) {
        Set<Long> want = new HashSet<>(ids);
        int n = 0;
        for (Map<String, Object> w : getSendWarnings(spjangcd, deductDate, deductType)) {
            long id = ((Number) w.get("id")).longValue();
            if (!want.contains(id)) continue;
            n += sqlRunner.execute(/* skip_tenant_check */
                    """
                    UPDATE cms_billing
                    SET warn_ack_sig = :sig, warn_ack_by = :uid, warn_ack_at = NOW(), _modified = NOW()
                    WHERE id = :id AND spjangcd = :sp AND status = 'PENDING'
                    """,
                    new MapSqlParameterSource("id", id).addValue("sp", spjangcd)
                            .addValue("sig", str(w.get("sig"))).addValue("uid", userId));
            log.info("[전송경고승인] id={} {} by {}", id, w.get("warn_texts"), userId);
        }
        return n;
    }

    /** ERP 청구의 '미수 → ERP 기준 출금계좌'. ERP 연결이 없거나 실패하면 빈 맵(이 항목만 건너뜀). */
    /** 반환: 미수키(misdate+misnum) → { 거래처코드 → ERP 기준 출금계좌 } */
    private Map<String, Map<String, String>> erpExpectedAccounts(String spjangcd, List<Map<String, Object>> bills) {
        Map<String, Map<String, String>> out = new HashMap<>();
        List<String> keys = bills.stream().map(b -> str(b.get("erp_mis_key")))
                .filter(k -> k.length() >= 8).distinct().collect(Collectors.toList());
        if (keys.isEmpty()) return out;

        Map<String, Object> erp = sqlRunner.getRow(/* skip_tenant_check */
                "SELECT host, port, db_name, username, password, custcd FROM tb_xa012_erp WHERE spjangcd = :sp",
                new MapSqlParameterSource("sp", spjangcd));
        if (erp == null) return out;

        String from = keys.stream().map(k -> k.substring(0, 8)).min(String::compareTo).get();
        String to   = keys.stream().map(k -> k.substring(0, 8)).max(String::compareTo).get();
        // TB_DA023 PK = custcd+spjangcd+cltcd+misgubun+misdate+misnum
        // → misdate+misnum만으로는 다른 거래처 미수와 겹칠 수 있어 거래처별로 모두 담는다
        Set<String> want = new HashSet<>(keys);
        String dbUrl = String.format("jdbc:sqlserver://%s:%s;databaseName=%s;encrypt=false",
                str(erp.get("host")), str(erp.get("port")), str(erp.get("db_name")));
        try {
            Class.forName("com.microsoft.sqlserver.jdbc.SQLServerDriver");
            try (java.sql.Connection conn = java.sql.DriverManager.getConnection(
                    dbUrl, str(erp.get("username")), str(erp.get("password")));
                 java.sql.PreparedStatement ps = conn.prepareStatement(
                         """
                         SELECT A.misdate, A.misnum, A.cltcd,
                                CASE WHEN EXISTS (SELECT 1 FROM TB_E101 e3 WITH(NOLOCK)
                                                   WHERE e3.custcd = A.custcd AND e3.spjangcd = A.spjangcd
                                                     AND e3.actcd = A.actcd AND e3.cmsflag = 1
                                                     AND e3.stdate <= A.misdate AND ISNULL(NULLIF(e3.enddate,''),'99991231') >= A.misdate
                                                     AND ISNULL(e3.contg,'') <> '04')
                                     THEN 1 ELSE 0 END AS site_cms,
                                E.accnum AS site_accnum, C.accnum AS clt_accnum
                         FROM TB_DA023 A WITH(NOLOCK)
                         LEFT JOIN TB_XCLIENT C WITH(NOLOCK) ON C.custcd = A.custcd AND C.cltcd = A.cltcd
                         OUTER APPLY (
                             SELECT TOP 1 e.accnum FROM TB_E101 e WITH(NOLOCK)
                             WHERE e.custcd = A.custcd AND e.spjangcd = A.spjangcd AND e.actcd = A.actcd
                               AND e.contg <> '04' AND NULLIF(LTRIM(RTRIM(e.accnum)),'') IS NOT NULL
                             ORDER BY e.stdate DESC
                         ) E
                         WHERE A.custcd = ? AND A.misdate >= ? AND A.misdate <= ?
                         """)) {
                ps.setString(1, str(erp.get("custcd")));
                ps.setString(2, from);
                ps.setString(3, to);
                try (java.sql.ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String k = str(rs.getString("misdate")) + str(rs.getString("misnum"));
                        if (!want.contains(k)) continue;
                        boolean siteCms = rs.getInt("site_cms") == 1;
                        // 현장 계약에 계좌가 있으면 현장 계좌, 없으면 거래처 계좌
                        String siteAcc = digits(rs.getString("site_accnum"));
                        String acc = (siteCms || StringUtils.hasText(siteAcc))
                                ? siteAcc : digits(rs.getString("clt_accnum"));
                        out.computeIfAbsent(k, x -> new HashMap<>())
                                .put(str(rs.getString("cltcd")), acc);
                    }
                }
            }
        } catch (Exception e) {
            // ERP 장애로 전송 전체를 막지 않는다. 나머지 경고(금액·다건·계좌변경)는 그대로 동작.
            log.error("[전송경고] {} ERP 계좌 대조 실패 — 이 항목만 건너뜀: {}", spjangcd, e.getMessage());
        }
        return out;
    }

    /** 계좌 비교용 — 숫자만 남긴다 */
    private static String digits(String v) {
        return v == null ? "" : v.replaceAll("[^0-9]", "");
    }

    public List<Map<String, Object>> previewErpBilling(String billingYm) {
        return previewErpBilling(billingYm, "REP");
    }

    public List<Map<String, Object>> previewErpBilling(String billingYm, String nameTypeParam) {
        return previewErpBilling(billingYm, nameTypeParam, null);
    }

    /**
     * 청구 누락 추적 — 지정한 미수번호가 청구생성 각 단계에서 어디서 왜 빠지는지 돌려준다.
     *  파워빌더 수납 여부는 추적 대상에 한해 무시하고 표시만 해서, 그 전 시점 상황을 재현한다.
     */
    public List<Map<String, Object>> traceErpBilling(String billingYm, List<String> keys) {
        Map<String, List<String>> trace = new LinkedHashMap<>();
        for (String k : keys) trace.put(k.trim(), new ArrayList<>());
        List<Map<String, Object>> rows = previewErpBilling(billingYm, "REP", trace);
        Map<String, Map<String, Object>> byKey = new HashMap<>();
        for (Map<String, Object> r : rows) byKey.put(str(r.get("erp_mis_key")), r);

        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<String, List<String>> e : trace.entrySet()) {
            Map<String, Object> t = new LinkedHashMap<>();
            t.put("erp_mis_key", e.getKey());
            List<String> steps = e.getValue();
            if (steps.isEmpty()) steps.add("ERP 조회 조건에서 탈락 (기간·CMS사용·계좌·식별번호·수납/이월/상계·잔액 중 하나)");
            Map<String, Object> r = byKey.get(e.getKey());
            if (r != null) {
                t.put("result", r.get("row_status"));
                t.put("member_id", r.get("member_id"));
                t.put("member_name", r.get("member_name"));
                t.put("match_by", r.get("match_by"));
                t.put("billing_amount", r.get("billing_amount"));
            } else {
                t.put("result", "목록에서 빠짐");
            }
            t.put("steps", steps);
            out.add(t);
        }
        return out;
    }

    private List<Map<String, Object>> previewErpBilling(String billingYm, String nameTypeParam,
                                                        Map<String, List<String>> trace) {
        String spjangcd = TenantContext.get();

        Map<String, Object> erp = sqlRunner.getRow(/* skip_tenant_check */
                "SELECT host, port, db_name, username, password, custcd FROM tb_xa012_erp WHERE spjangcd = :spjangcd",
                new MapSqlParameterSource("spjangcd", spjangcd));
        if (erp == null) throw new IllegalStateException("ERP 접속정보가 없습니다.");

        String custcd = str(erp.get("custcd"));
        String dbUrl = String.format("jdbc:sqlserver://%s:%s;databaseName=%s;encrypt=false",
                str(erp.get("host")), str(erp.get("port")), str(erp.get("db_name")));

        // 표시명(SITE=현장명 / REP=대표거래처명). 화면에서 고른 값을 그대로 쓴다.
        //  예전에는 "REP" 하드코딩이라 화면에서 현장명을 골라도 거래처명이 저장됐다.
        String nameType = "SITE".equalsIgnoreCase(nameTypeParam) ? "SITE" : "REP";


        try { Class.forName("com.microsoft.sqlserver.jdbc.SQLServerDriver"); }
        catch (ClassNotFoundException e) { throw new IllegalStateException("MSSQL 드라이버 없음"); }

        // 이미 가져온 erp_mis_key (중복 표시용)
        //  ★ 청구월 판정이 귀속년월/매출일자 둘 다 허용이라, 같은 미수가 인접한 달 청구에서
        //    다시 후보가 될 수 있다. 앞뒤 한 달 청구분까지 봐서 이중 생성을 막는다.
        List<Map<String, Object>> existingKeys = sqlRunner.getRows(/* skip_tenant_check */
                """
                SELECT b.erp_mis_key, m.cltcd
                FROM cms_billing b
                LEFT JOIN cms_member m ON m.id = b.member_id
                WHERE b.spjangcd = :spjangcd
                AND b.billing_ym IN (:prevYm, :billingYm, :nextYm)
                AND b.erp_mis_key IS NOT NULL
                """,
                new MapSqlParameterSource("spjangcd", spjangcd)
                        .addValue("billingYm", billingYm)
                        .addValue("prevYm", prevYyyymm(billingYm))
                        .addValue("nextYm", nextYyyymm(billingYm)));
        // ★ 미수번호는 거래처가 달라도 겹칠 수 있어 '미수키|거래처코드'로 중복을 본다.
        //   납부자 거래처코드가 비어 있는 옛 청구건은 판단할 수 없으니 미수키만으로 본다(안전 쪽).
        Set<String> existingMisKeys   = new HashSet<>();   // 미수키|거래처
        Set<String> existingKeyOnly   = new HashSet<>();   // 거래처 모르는 미수키
        for (Map<String, Object> r : existingKeys) {
            String k = str(r.get("erp_mis_key"));
            String c = str(r.get("cltcd"));
            if (StringUtils.hasText(c)) existingMisKeys.add(k + "|" + c.toUpperCase());
            else                         existingKeyOnly.add(k);
        }

        List<Map<String, Object>> list = new ArrayList<>();

        try (java.sql.Connection conn = java.sql.DriverManager.getConnection(
                dbUrl, str(erp.get("username")), str(erp.get("password")))) {

            // 기준 테이블: TB_DA023(미수 원장). 파워빌더 PROC_CMS_R mode 03/04 와 동일 조건.
            //  - 유지보수(관리) 매출만  : gubun IN (TB_DA020 where jgubun='1')
            //  - 이미 입금된 건 제외    : TB_DA026 수납분 제외 + 잔액>0(부분입금 반영)
            //  - 파워빌더 CMS 출금 성공분 제외 : TB_CMSEB21 / TB_CMSEC21 ENDFLAG='Y'
            //    → 이 둘만 SQL 이 아니라 아래에서 키셋으로 미리 읽어 자바에서 거른다(사유는 pbPaidKeys).
            //    (병행 가동 중이라 현재도 유효한 조건. 2026-08 이후분만 387건 걸린다.)
            //
            //  ※ 성능: 제외 3건은 예전에 `A.misdate + A.misnum NOT IN (SELECT misdate+misnum ...)`
            //    이었다. 문자열 연결이라 인덱스를 못 쓰고 custcd 조건도 없어서 전 법인 데이터를
            //    매번 통째로 훑었다. 컬럼별 NOT EXISTS + custcd 로 바꿔 TB_DA026 PK
            //    (custcd, spjangcd, cltcd, misdate, misnum) 선두를 타게 한다.
            //    NOT IN 은 서브쿼리에 NULL 이 하나만 섞여도 결과가 통째로 0건이 되는 함정도 있었다.
            //    기간도 LEFT(misdate,6) IN (?,?) 대신 범위 조건으로 줘 IX_TB_DA023(misdate,...)
            //    를 시크로 쓴다.
            //  - 이월(bemisdate)/상계(sangdate) 건 제외
            String sql = """
                SELECT
                    A.cltcd,
                    A.actcd,
                    A.misdate,
                    A.misnum,
                    A.yyyymm,                          -- 귀속년월 (몇 월분 매출인지)
                    C.cltnm                           AS member_name_rep,
                    F.actnm                           AS member_name_site,
                    COALESCE(NULLIF(LTRIM(RTRIM(C.autoflag)),''),
                             NULLIF(LTRIM(RTRIM(E.autoflag)),'')) AS autoflag,
                    -- ★ 오매칭 방지용: ERP가 보는 '이 미수를 뺄 계좌'
                    --   현장이 자기 계좌로 CMS 를 쓰면(E101.cmsflag=1) 현장 계좌, 아니면 거래처 계좌.
                    --   ★ 현장 CMS 여부는 '미수일자에 유효한 계약'만 본다. 끝난 옛 계약의 cmsflag=1 까지 보면
                    --     갱신하면서 CMS 를 뺀 현장(=거래처 대납)이 NO_SITE_MEMBER 로 막힌다.
                    --     (정우 거성리젠시 신사동21-14 022566, 한주파크빌 022504)
                    CASE WHEN EXISTS (SELECT 1 FROM TB_E101 e3 WITH(NOLOCK)
                                       WHERE e3.custcd = A.custcd AND e3.spjangcd = A.spjangcd
                                         AND e3.actcd = A.actcd AND e3.cmsflag = 1
                                                     AND e3.stdate <= A.misdate AND ISNULL(NULLIF(e3.enddate,''),'99991231') >= A.misdate
                                         AND ISNULL(e3.contg,'') <> '04')
                         THEN 1 ELSE 0 END             AS site_cms,
                    E.accnum                           AS site_accnum,
                    C.accnum                           AS clt_accnum,
                    -- ★ 금액 컬럼이 float 라 88000 이 87999.9999... 로 계산될 수 있다.
                    --   그대로 getLong 하면 소수점이 잘려 1원이 빠지므로 반올림해서 정수로 넘긴다.
                    CAST(ROUND(A.misamt - ISNULL(A.bamt,0)   - ISNULL(A.jamt,0)  - ISNULL(A.sunamt,0)
                                        - ISNULL(A.gamt,0)   - ISNULL(A.csamt,0) - ISNULL(A.cmar,0)
                                        - ISNULL(A.dcamt,0), 0) AS BIGINT) AS billing_amount
                FROM TB_DA023 A WITH(NOLOCK)
                INNER JOIN TB_XCLIENT C WITH(NOLOCK)
                    ON A.cltcd = C.cltcd
                    AND C.custcd = ?
                LEFT JOIN TB_E601 F WITH(NOLOCK)
                    ON F.custcd = A.custcd
                    AND F.actcd = A.actcd
                OUTER APPLY (
                    SELECT TOP 1 e.accnum, e.cmsrnum, e.autoflag
                    FROM TB_E101 e WITH(NOLOCK)
                    WHERE e.custcd = A.custcd AND e.spjangcd = A.spjangcd AND e.actcd = A.actcd
                      AND e.contg <> '04'
                      AND NULLIF(LTRIM(RTRIM(e.accnum)),'') IS NOT NULL
                    ORDER BY e.stdate DESC
                ) E
                WHERE A.custcd = ?
                AND A.misdate >= ? AND A.misdate < ?
                AND A.gubun IN (SELECT artcd FROM TB_DA020 WITH(NOLOCK) WHERE jgubun = '1')
                AND NOT EXISTS (SELECT 1 FROM TB_DA026 D WITH(NOLOCK)
                                 WHERE D.custcd  = A.custcd
                                   AND D.misdate = A.misdate
                                   AND D.misnum  = A.misnum)
                AND (A.bemisdate + A.bemisnum IS NULL OR LEN(A.bemisdate + A.bemisnum) = 0)
                AND (A.sangdate IS NULL OR LEN(ISNULL(A.sangdate,'')) = 0)
                AND (A.misamt - ISNULL(A.bamt,0)   - ISNULL(A.jamt,0)  - ISNULL(A.sunamt,0)
                              - ISNULL(A.gamt,0)   - ISNULL(A.csamt,0) - ISNULL(A.cmar,0)
                              - ISNULL(A.dcamt,0)) > 0
                AND ( NULLIF(LTRIM(RTRIM(C.accnum)),'')  IS NOT NULL
                   OR NULLIF(LTRIM(RTRIM(E.accnum)),'')  IS NOT NULL )
                AND ( NULLIF(LTRIM(RTRIM(C.cmsrnum)),'') IS NOT NULL
                   OR NULLIF(LTRIM(RTRIM(E.cmsrnum)),'') IS NOT NULL )
                -- ★ ERP에서 CMS 자동이체를 쓰는 건만 청구 대상이다.
                --   거래처 단위는 XCLIENT.allchk=1, 현장 단위는 E101.cmsflag=1.
                --   이 조건이 없으면 ERP에서 CMS 를 끔 거래처도 cms_member 가 남아 있는 한
                --   계속 추천돼 생성된다. (미르에셋·효진기공·헤리티지1 사례)
                AND ( ISNULL(C.allchk, 0) = 1
                   OR EXISTS (SELECT 1 FROM TB_E101 e2 WITH(NOLOCK)
                               WHERE e2.custcd = A.custcd AND e2.spjangcd = A.spjangcd
                                 AND e2.actcd = A.actcd
                                 AND e2.cmsflag = 1 AND ISNULL(e2.contg,'') <> '04'
                                 AND e2.stdate <= A.misdate AND ISNULL(NULLIF(e2.enddate,''),'99991231') >= A.misdate) )
                ORDER BY A.cltcd, A.misdate
                """;

            String prevYm = prevYyyymm(billingYm);
            // 기간은 [전월 1일, 익월 1일) 반개구간으로 준다. LEFT(misdate,6) 처럼
            // 컬럼에 함수를 씌우지 않아야 misdate 인덱스를 시크로 쓴다.
            String misFrom = prevYm + "01";                     // 포함
            // ★ 청구월은 매출일자가 아니라 귀속년월(yyyymm)로 판단한다.
            //   말일이 주말이면 'N월분' 매출이 다음 달 첫 영업일 날짜로 잡힌다
            //   (정우 로즈힐 등: 10월분 매출이 20261102). 그래서 조회 범위는
            //   매출일자 기준으로 한 달 더 넓혀 두고, 월 판정은 아래에서 yyyymm 으로 한다.
            String misTo   = nextYyyymm(nextYyyymm(billingYm)) + "01";  // 미포함

            // ★ 파워빌더 CMS 출금 성공분(EB21/EC21) 은 SQL 의 NOT EXISTS 로 걸지 않고
            //   해당 기간 키만 한 번 읽어 메모리에서 거른다.
            //   TB_CMSEB21 은 PK 가 (custcd, spjangcd, REQDATE, REQCUSTCD, BANKCLTCD, REQNUM)
            //   이라 MISDATE/MISNUM 에 인덱스가 없다. 상관 서브쿼리로 두면 미수 한 건마다
            //   3만 행을 스캔해서 이 조건 하나로 6초가 나갔다.
            //   여기서는 스캔이 기간당 한 번뿐이고 결과도 수백 건이라 부담이 없다.
            //   (ERP DB 에 인덱스를 추가하지 않기 위한 선택. 인덱스를 넣을 수 있게 되면
            //    NOT EXISTS 로 되돌리는 편이 생성 경로까지 함께 단순해진다.)
            Set<String> pbPaidKeys = new HashSet<>();
            String pbSql = """
                SELECT MISDATE, MISNUM FROM TB_CMSEB21 WITH(NOLOCK)
                 WHERE custcd = ? AND ENDFLAG = 'Y'
                   AND MISDATE >= ? AND MISDATE < ?
                UNION
                SELECT MISDATE, MISNUM FROM TB_CMSEC21 WITH(NOLOCK)
                 WHERE custcd = ? AND ENDFLAG = 'Y'
                   AND MISDATE >= ? AND MISDATE < ?
                """;
            try (java.sql.PreparedStatement pbPs = conn.prepareStatement(pbSql)) {
                pbPs.setString(1, custcd);  pbPs.setString(2, misFrom);  pbPs.setString(3, misTo);
                pbPs.setString(4, custcd);  pbPs.setString(5, misFrom);  pbPs.setString(6, misTo);
                try (java.sql.ResultSet pbRs = pbPs.executeQuery()) {
                    while (pbRs.next()) {
                        pbPaidKeys.add(str(pbRs.getString("MISDATE")) + str(pbRs.getString("MISNUM")));
                    }
                }
            }

            // ★ 회원은 한 번만 읽어 메모리 인덱스로 쓴다.
            //   예전에는 ERP 미수 한 건마다 cms_member 를 조회해서, 미수가 수백 건이면
            //   그만큼 쿼리가 나가 미리보기가 느렸다.
            //   actcd(현장) / cltcd(거래처) 는 코드 체계가 달라 번호대가 겹치므로 맵을 분리한다.
            //   현장 회원은 소속 거래처의 cltcd 도 갖고 있으니 byCltcd 에는 넣지 않는다.
            Map<String, Map<String, Object>> memberByActcd = new HashMap<>();
            Map<String, Map<String, Object>> memberByCltcd = new HashMap<>();
            Map<Long, Set<String>> oldAccs = changedOldAccounts(spjangcd);
            for (Map<String, Object> m : sqlRunner.getRows(/* skip_tenant_check */
                    """
                    SELECT id, member_name, member_no, bank_code, bank_account,
                           account_holder, deduct_day, agree_yn, deduct_month_type,
                           actcd, cltcd
                    FROM cms_member
                    WHERE spjangcd = :spjangcd AND status = 'ACTIVE'
                    ORDER BY CASE WHEN agree_yn = 'Y' THEN 0 ELSE 1 END, id
                    """,
                    new MapSqlParameterSource("spjangcd", spjangcd))) {
                String mAct = str(m.get("actcd"));
                String mClt = str(m.get("cltcd"));
                if (StringUtils.hasText(mAct))       memberByActcd.putIfAbsent(mAct, m);
                else if (StringUtils.hasText(mClt))  memberByCltcd.putIfAbsent(mClt, m);
            }

            try (java.sql.PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setString(1, custcd);
                ps.setString(2, custcd);
                ps.setString(3, misFrom);
                ps.setString(4, misTo);

                try (java.sql.ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String cltcd         = rs.getString("cltcd");
                        String actcd         = rs.getString("actcd");
                        String misdate       = rs.getString("misdate");
                        String misnum        = rs.getString("misnum");
                        String misKey        = misdate + misnum;
                        // 파워빌더 CMS 로 이미 걷은 건 (기존 SQL 의 EB21/EC21 NOT EXISTS 대체)
                        List<String> tr = (trace != null) ? trace.get(misKey) : null;
                        if (tr != null) tr.add("ERP 조회 통과 (cltcd=" + rs.getString("cltcd") + ", actcd=" + rs.getString("actcd") + ")");
                        if (pbPaidKeys.contains(misKey)) {
                            if (tr == null) continue;
                            tr.add("파워빌더(MS) 수납됨 — 평소엔 여기서 빠짐, 추적이라 계속 진행");
                        }
                        long   billingAmount = Math.round(rs.getDouble("billing_amount"));   // DA023 잔액(부분입금 차감 후), 반올림
                        String autoflag      = str(rs.getString("autoflag"));
                        // 청구월 판정: 매출일자 월 또는 귀속년월 중 하나라도 맞으면 대상.
                        //  - 매출일자 월: 기존 동작 그대로 (다른 업체 영향 없음)
                        //  - 귀속년월: 말일이 주말이라 다음 달 날짜로 잡힌 'N월분' 매출 구제
                        String misYm         = (misdate != null && misdate.length() >= 6) ? misdate.substring(0, 6) : "";
                        String acctYmRaw     = digits(rs.getString("yyyymm"));
                        String acctYm        = acctYmRaw.length() >= 6 ? acctYmRaw.substring(0, 6) : "";
                        String nameRep       = rs.getString("member_name_rep");   // 대표거래처명(XCLIENT.cltnm)
                        String nameSite      = rs.getString("member_name_site");  // 현장명(E601.actnm)
                        if (!StringUtils.hasText(nameSite)) nameSite = nameRep;    // 현장명 없으면 대표명
                        if (!StringUtils.hasText(nameRep))  nameRep  = nameSite;
                        // 기관 기본값(SITE/REP)에 따른 기본 표시명. 화면 토글이 site/rep로 전환.
                        String memberName    = "SITE".equalsIgnoreCase(nameType) ? nameSite : nameRep;

                        if (billingAmount <= 0) { if (tr != null) tr.add("잔액 0 이하로 탈락"); continue; }

                        // 현장(actcd) 우선 → 없으면 거래처(cltcd).
                        //  한 거래처 밑에 현장이 여럿일 수 있고(지원에셋 00811 ← CS메디컬 00779 +
                        //  검단센트럴시티 00756), 현장에 CMS 회원이 있으면 그 회원이,
                        //  없으면(cmsflag 미사용) 거래처가 대납하는 구조다.
                        Map<String, Object> member = null;
                        boolean siteCms = rs.getInt("site_cms") == 1;
                        boolean bySite  = false;
                        if (StringUtils.hasText(actcd)) {
                            member = memberByActcd.get(actcd);
                            // ★ 현장코드로 찾은 납부자가 다른 거래처 소속이면 쓰지 않는다.
                            //   현장코드와 거래처코드는 번호 체계가 달라 겹칠 수 있어서,
                            //   소속 거래처까지 같아야 같은 현장으로 본다(남의 계좌 출금 방지).
                            if (member != null) {
                                String mClt = str(member.get("cltcd"));
                                if (StringUtils.hasText(mClt) && StringUtils.hasText(cltcd)
                                        && !mClt.equalsIgnoreCase(cltcd)) {
                                    if (tr != null) tr.add("현장코드 " + actcd + " 납부자가 다른 거래처(" + mClt + ") 소속이라 제외");
                                    member = null;
                                }
                            }
                            bySite = member != null;
                        }
                        // ★ 거래처 대납 폴백은 '현장이 CMS 를 안 쓸 때'만 허용한다.
                        //   현장이 자기 계좌로 CMS 를 쓰는데 우리 쪽에 현장 납부자가 없으면,
                        //   같은 거래처의 다른 납부자에게 붙이면 남의 계좌에서 출금된다(정우 연남동엘르빌 0827 사례).
                        boolean siteMemberMissing = StringUtils.hasText(actcd) && member == null && siteCms;
                        if (member == null && !siteMemberMissing && StringUtils.hasText(cltcd)) {
                            member = memberByCltcd.get(cltcd);
                        }
                        // ERP 기준 출금계좌 (숫자만)
                        String erpAccnum = digits(siteCms ? rs.getString("site_accnum") : rs.getString("clt_accnum"));
                        // ★ 현장 CMS 인데 현장 납부자가 없어도, 거래처 납부자 계좌가 현장 CMS 계좌와 같으면
                        //   같은 계좌에서 빠지는 것이니 거래처 납부자로 붙인다(현서 부강주택관리 3차 130715 사례).
                        //   계좌가 다르면 남의 계좌 출금 위험이라 여전히 NO_SITE_MEMBER 로 둔다.
                        if (siteMemberMissing && StringUtils.hasText(cltcd) && StringUtils.hasText(erpAccnum)) {
                            Map<String, Object> cm = memberByCltcd.get(cltcd);
                            if (cm != null && erpAccnum.equals(digits(str(cm.get("bank_account"))))) {
                                member = cm;
                                siteMemberMissing = false;
                                if (tr != null) tr.add("현장 CMS 납부자 없음 → 거래처 납부자 계좌가 현장 계좌와 같아 거래처 납부자로 연결");
                            }
                        }

                        // 당월/익월 판단: cms_member.deduct_month_type 우선, 없으면 ERP XCLIENT.autoflag 폴백
                        //  익월(NEXT / autoflag=2) → 전월 발생 미수를 이번 달 청구, 그 외 → 당월 미수
                        String monthType = (member != null && StringUtils.hasText(str(member.get("deduct_month_type"))))
                                ? str(member.get("deduct_month_type"))
                                : ("2".equals(autoflag) ? "NEXT" : "CURRENT");
                        String expectYm  = "NEXT".equalsIgnoreCase(monthType) ? prevYm : billingYm;
                        if (!expectYm.equals(misYm) && !expectYm.equals(acctYm)) {
                            if (tr != null) tr.add("청구월 불일치로 탈락 (납부자 " + monthType + " → 기대 " + expectYm + ", 미수월 " + misYm + ", 귀속년월 " + acctYm + ")");
                            continue;
                        }

                        String rowStatus;
                        Object memberId = null;
                        String deductDay = "", deductDate = "";
                        String dispName = memberName;
                        String bankCode = "", bankAccount = "", accountHolder = "";

                        // ★ cms_member 에 매칭되는 납부자가 없는 건은 목록에서 아예 제외한다.
                        //   CMS 대상이 아닌 ERP 거래처까지 노출되어 "이건 왜 나오냐"는 혼선이 생김.
                        //   (생성 대상이 아니므로 제외해도 결과는 동일하다.)
                        if (tr != null) tr.add(member != null
                                ? "납부자 매칭: " + str(member.get("member_name")) + " (id=" + member.get("id") + ", " + (bySite ? "현장코드" : "거래처코드") + ")"
                                : (siteMemberMissing ? "현장 CMS 납부자 없음" : "납부자 못 찾음 (현장 " + actcd + " / 거래처 " + cltcd + ")"));
                        if (member == null && !siteMemberMissing) continue;

                        // ★ 표시명은 실제 청구가 들어갈 납부자(cms_member) 기준으로 낸다.
                        //   ERP 원본명(거래처/현장)을 그대로 쓰면, 한 거래처 밑 현장이 여럿일 때
                        //   서로 다른 납부자로 나가는 건이 같은 이름으로 보여 구분이 안 된다.
                        if (member != null && StringUtils.hasText(str(member.get("member_name")))) {
                            dispName = str(member.get("member_name"));
                        }

                        // 매칭된 납부자 계좌가 ERP 출금계좌와 다르면 '계좌불일치' 경고. 생성은 막지 않는다.
                        //  (고객이 계좌를 바꿨는데 ERP 반영이 늦는 경우가 많아, 막으면 청구가 누락된다.
                        //   출금은 납부자(cms_member)의 등록 계좌로 나간다.)
                        boolean accountDiff = member != null && StringUtils.hasText(erpAccnum)
                                && !erpAccnum.equals(digits(str(member.get("bank_account"))))
                                // ERP 가 계좌변경 전 구계좌를 들고 있는 건 불일치로 보지 않는다(ERP 미반영)
                                && !isOldAccountOf(oldAccs, member.get("id"), erpAccnum);

                        if (existingMisKeys.contains(misKey + "|" + str(cltcd).toUpperCase()) || existingKeyOnly.contains(misKey)) {
                            rowStatus = "DUP";
                        } else if (siteMemberMissing) {
                            rowStatus = "NO_SITE_MEMBER";      // 현장 CMS 납부자 미등록 — 대납 폴백 금지
                            dispName  = nameSite;
                        } else if (!"Y".equals(str(member.get("agree_yn")))) {
                            rowStatus = "NOT_AGREED";
                            memberId  = member.get("id");
                        } else {
                            // ACCOUNT_DIFF: ERP 출금계좌 ≠ 납부자 계좌 — 경고 표시만, OK 와 같이 생성 가능
                            rowStatus     = accountDiff ? "ACCOUNT_DIFF" : "OK";
                            memberId      = member.get("id");
                            deductDay     = str(member.get("deduct_day"));
                            deductDate    = calcDeductDate(billingYm, deductDay);
                            bankCode      = str(member.get("bank_code"));
                            bankAccount   = str(member.get("bank_account"));
                            accountHolder = str(member.get("account_holder"));
                        }

                        Map<String, Object> row = new HashMap<>();
                        row.put("erp_mis_key",    misKey);
                        row.put("cltcd",          cltcd);
                        row.put("actcd",          actcd);
                        row.put("member_id",      memberId);
                        row.put("member_name",      dispName);
                        row.put("member_name_rep",  nameRep);
                        row.put("member_name_site", nameSite);
                        row.put("billing_amount", billingAmount);
                        row.put("bank_code",      bankCode);
                        row.put("bank_account",   bankAccount);
                        row.put("account_holder", accountHolder);
                        row.put("deduct_day",     deductDay);
                        row.put("deduct_date",    deductDate);
                        row.put("row_status",     rowStatus);
                        row.put("erp_accnum",     erpAccnum);
                        row.put("match_by",       bySite ? "SITE" : "CLIENT");
                        if (tr != null) tr.add("판정: " + rowStatus);
                        list.add(row);
                    }
                }
            }
        } catch (Exception e) {
            log.error("[ERP청구-preview] 실패 spjangcd={}: {}", spjangcd, e.getMessage(), e);
            throw new IllegalStateException("ERP 미수금 조회 실패: " + e.getMessage());
        }

        return list;
    }

    /**
     * 모달에서 선택된 erp_mis_key 목록으로만 cms_billing 생성.
     * sendDate(출금신청일)는 사용자가 지정한 값을 그대로 사용. 출금일(deduct_date)은 cms_member 약정일 기준 계산.
     */
    /** 구버전 시그니처 유지 — 출금일 일괄지정 없이 호출하는 경로용. */
    @Transactional
    public Map<String, Object> createErpBilling(String billingYm, String sendDate,
                                                List<String> selectedKeys, String userId) {
        return createErpBilling(billingYm, sendDate, selectedKeys, null, userId);
    }

    /**
     * @param deductDateOverride 출금일 일괄지정(yyyyMMdd). 비어 있으면 납부자별 약정일로 자동 계산.
     *        전월치를 뒤늦게 청구할 때 약정일이 이미 지난 날짜가 되므로 화면에서 지정할 수 있게 한다.
     */
    @Transactional
    public Map<String, Object> createErpBilling(String billingYm, String sendDate,
                                                List<String> selectedKeys,
                                                String deductDateOverride, String userId) {
        return createErpBilling(billingYm, sendDate, selectedKeys, deductDateOverride, userId, "REP");
    }

    /**
     * @param nameTypeParam 청구건에 저장할 표시명. SITE=현장명, REP=대표거래처명(기본).
     */
    @Transactional
    public Map<String, Object> createErpBilling(String billingYm, String sendDate,
                                                List<String> selectedKeys,
                                                String deductDateOverride, String userId,
                                                String nameTypeParam) {
        String spjangcd = TenantContext.get();
        int inserted = 0, skipped = 0;
        List<Map<String, String>> notFound = new ArrayList<>();

        if (selectedKeys == null || selectedKeys.isEmpty()) {
            throw new IllegalStateException("선택된 청구 건이 없습니다.");
        }
        if (!StringUtils.hasText(sendDate)) {
            throw new IllegalStateException("출금신청일을 지정하세요.");
        }
        sendDate = sendDate.replace("-", "");

        // 출금일 일괄지정: 휴일이면 다음 영업일로 보정한다.
        String fixedDeductDate = null;
        if (StringUtils.hasText(deductDateOverride)) {
            fixedDeductDate = cmsHolidayService.getNextBusinessDay(deductDateOverride.replace("-", ""));
        }

        Set<String> wanted = new HashSet<>();
        for (String k : selectedKeys) wanted.add(k == null ? "" : k.trim().toUpperCase());

        // preview로 후보를 다시 만들어 선택분만 신뢰성 있게 생성 (금액/회원 재검증)
        List<Map<String, Object>> candidates = previewErpBilling(billingYm, nameTypeParam);

        for (Map<String, Object> c : candidates) {
            String misKey = str(c.get("erp_mis_key"));
            // ★ 미수번호(매출일자+번호)는 거래처가 달라도 겹칠 수 있다(정우 정진빌딩·뉴명지빌딩 202610120630).
            //   화면은 '미수키|거래처코드'로 보내므로 거래처까지 맞는 건만 생성한다.
            //   (구버전 화면이 미수키만 보내면 예전처럼 미수키로만 비교)
            String selKey = misKey + "|" + str(c.get("cltcd")).toUpperCase();
            if (!wanted.contains(selKey) && !wanted.contains(misKey)) continue;

            String rowStatus = str(c.get("row_status"));
            String memberName = str(c.get("member_name"));

            if (!"OK".equals(rowStatus) && !"ACCOUNT_DIFF".equals(rowStatus)) {
                // DUP / NOT_AGREED / NO_SITE_MEMBER 는 생성 안 함 (ACCOUNT_DIFF 는 경고만, 생성함)
                notFound.add(Map.of("cltcd", str(c.get("cltcd")),
                        "member_name", memberName + "(" + rowStatus + ")"));
                skipped++;
                continue;
            }

            String deductDate = StringUtils.hasText(fixedDeductDate)
                    ? fixedDeductDate                       // 화면에서 일괄지정한 출금일
                    : str(c.get("deduct_date"));            // 납부자별 약정일 기준 자동계산
            String deductDay  = str(c.get("deduct_day"));
            long   amount     = ((Number) c.get("billing_amount")).longValue();
            String billingSeq = generateBillingSeq(spjangcd, billingYm);

            MapSqlParameterSource param = new MapSqlParameterSource();
            param.addValue("spjangcd",      spjangcd);
            param.addValue("billingYm",     billingYm);
            param.addValue("memberId",      c.get("member_id"));
            param.addValue("memberName",    memberName);
            param.addValue("bankCode",      c.get("bank_code"));
            param.addValue("bankAccount",   c.get("bank_account"));
            param.addValue("accountHolder", c.get("account_holder"));
            param.addValue("deductDay",     deductDay);
            param.addValue("billingAmount", amount);
            param.addValue("deductDate",    deductDate);
            param.addValue("sendDate",      sendDate);        // 사용자 지정 출금신청일
            param.addValue("erpMisKey",     misKey);
            param.addValue("userId",        userId);
            param.addValue("billingSeq",    billingSeq);

            int rows = sqlRunner.execute(/* skip_tenant_check */
                    """
                    INSERT INTO cms_billing (
                        spjangcd, billing_ym, billing_seq,
                        member_id, member_name,
                        bank_code, bank_account, account_holder,
                        deduct_day, billing_amount, deduct_date, send_date,
                        deduct_type, status, erp_mis_key,
                        _creater_id, _created, _modifier_id, _modified
                    ) VALUES (
                        :spjangcd, :billingYm, :billingSeq,
                        :memberId, :memberName,
                        :bankCode, :bankAccount, :accountHolder,
                        :deductDay, :billingAmount, :deductDate, :sendDate,
                        'EB', 'PENDING', :erpMisKey,
                        :userId, NOW(), :userId, NOW()
                    )
                    """, param);

            if (rows > 0) inserted++;
            else { skipped++; }
        }

        log.info("[ERP청구-create] 완료 spjangcd={} 신규={} 스킵={} 미등록={}",
                spjangcd, inserted, skipped, notFound.size());

        return Map.of("inserted", inserted, "skipped", skipped, "notFound", notFound);
    }

    private String calcDeductDate(String yyyymm, String deductDay) {
        if (!StringUtils.hasText(deductDay)) deductDay = "25";
        int year  = Integer.parseInt(yyyymm.substring(0, 4));
        int month = Integer.parseInt(yyyymm.substring(4, 6));
        LocalDate base = LocalDate.of(year, month, 1);

        if ("99".equals(deductDay)) {
            LocalDate lastDay = base.withDayOfMonth(base.lengthOfMonth());
            return cmsHolidayService.getPrevBusinessDay(
                    lastDay.format(DateTimeFormatter.ofPattern("yyyyMMdd")));
        }
        int day = Integer.parseInt(deductDay);
        if (day > base.lengthOfMonth()) day = base.lengthOfMonth();
        return cmsHolidayService.getNextBusinessDay(
                LocalDate.of(year, month, day).format(DateTimeFormatter.ofPattern("yyyyMMdd")));
    }

    private String str(Object v) { return v != null ? v.toString() : ""; }

    /** YYYYMM의 전월 YYYYMM 반환 (익월 청구 거래처의 전월 미수 조회용) */
    private String nextYyyymm(String yyyymm) {
        if (yyyymm == null || yyyymm.length() < 6) return yyyymm;
        try {
            int y = Integer.parseInt(yyyymm.substring(0, 4));
            int m = Integer.parseInt(yyyymm.substring(4, 6));
            m++; if (m == 13) { m = 1; y++; }
            return String.format("%04d%02d", y, m);
        } catch (NumberFormatException e) {
            return yyyymm;
        }
    }

    private String prevYyyymm(String yyyymm) {
        if (yyyymm == null || yyyymm.length() < 6) return yyyymm;
        try {
            int y = Integer.parseInt(yyyymm.substring(0, 4));
            int m = Integer.parseInt(yyyymm.substring(4, 6));
            m--; if (m == 0) { m = 12; y--; }
            return String.format("%04d%02d", y, m);
        } catch (NumberFormatException e) {
            return yyyymm;
        }
    }

    /**
     * 수동 청구 생성 전 약정일별 청구 가능 건수 조회
     * - 오늘 기준 청구 가능한 약정일만 반환
     * - 이미 해당 월에 청구된 건은 제외
     */
    public List<Map<String, Object>> getDeductDaySummary(String billingYm, String deductType) {
        String spjangcd = TenantContext.get();
        YearMonth ym = YearMonth.parse(billingYm, DateTimeFormatter.ofPattern("yyyyMM"));
        String firstDay = ym.atDay(1).format(DateTimeFormatter.ofPattern("yyyyMMdd"));
        String lastDay  = ym.atEndOfMonth().format(DateTimeFormatter.ofPattern("yyyyMMdd"));
        String monthStr = String.valueOf(ym.getMonthValue());
        String todayStr = LocalDate.now().format(DateTimeFormatter.ofPattern("yyyyMMdd"));
        String effectiveDeductType = deductType != null ? deductType : "EB";
        int nowHour = java.time.LocalTime.now().getHour();

        // 청구 가능한 납부자 조회 — 이력으로 회원을 막지 않는다 (NOT EXISTS 제거)
        List<Map<String, Object>> members = sqlRunner.getRows("""
    SELECT m.id, m.deduct_day, m.deduct_amount, m.pause_start_date, m.pause_end_date
    FROM cms_member m
    WHERE m.spjangcd  = :spjangcd
      AND m.status    = 'ACTIVE'
      AND m.agree_yn  = 'Y'
      AND m.start_date <= :lastDay
      AND m.end_date   >= :firstDay
      AND (
          m.cycle_type = 'REGULAR'
          OR (m.cycle_type = 'IRREGULAR' AND :monthStr = ANY(STRING_TO_ARRAY(m.cycle_months, ',')))
      )
    ORDER BY m.deduct_day
    """,
                new MapSqlParameterSource()
                        .addValue("spjangcd",   spjangcd)
                        .addValue("firstDay",   firstDay)
                        .addValue("lastDay",    lastDay)
                        .addValue("monthStr",   monthStr));

        // 약정일별로 그룹핑하면서 청구 가능 여부 체크
        Map<String, Integer> dayCntMap    = new LinkedHashMap<>();
        Map<String, Boolean> dayAvailMap  = new LinkedHashMap<>();
        Map<String, String>  dayReasonMap = new LinkedHashMap<>();

        for (Map<String, Object> m : members) {
            String deductDay = (String) m.get("deduct_day");
            if (deductDay == null || deductDay.isEmpty()) continue;

            // 중지 기간 체크
            if (isPausedInBillingMonth(m, ym)) continue;

            // 출금일 계산
            String deductDate = "99".equals(deductDay) ? lastDay : billingYm + deductDay;
            deductDate = cmsHolidayService.getNextBusinessDay(deductDate);

            // ⭐ 이번 출금일에 이미 유효한 청구(PENDING/REQUESTED/SUCCESS)가 있으면 카운트 제외
            //    (생성 로직과 동일 기준 — FAIL/ERROR/CANCEL은 재청구 대상이므로 카운트에 포함)
            Map<String, Object> dup = sqlRunner.getRow("""
            SELECT 1 FROM cms_billing
            WHERE spjangcd    = :spjangcd
              AND member_id   = :memberId
              AND deduct_type = :deductType
              AND deduct_date = :deductDate
              AND status IN ('PENDING','REQUESTED','SUCCESS')
              AND COALESCE(is_recharge, 'N') <> 'Y'
            LIMIT 1
            """,
                    new MapSqlParameterSource()
                            .addValue("spjangcd",   spjangcd)
                            .addValue("memberId",   ((Number) m.get("id")).longValue())
                            .addValue("deductType", effectiveDeductType)
                            .addValue("deductDate", deductDate));
            if (dup != null) continue;

            // 청구 가능 여부 판단
            boolean available = true;
            String reason = "";

            if (deductDate.compareTo(todayStr) < 0) {
                available = false;
                reason = "출금일 경과";
            } else if ("EB".equals(effectiveDeductType)) {
                String deadlineDay = cmsHolidayService.getPrevBusinessDay(
                        LocalDate.parse(deductDate, DateTimeFormatter.ofPattern("yyyyMMdd"))
                                .minusDays(1).format(DateTimeFormatter.ofPattern("yyyyMMdd")));
                if (deadlineDay.compareTo(todayStr) < 0) {
                    available = false;
                    reason = "신청마감 경과";
                } else if (deadlineDay.equals(todayStr) && nowHour >= 17) {
                    available = false;
                    reason = "오늘 17시 마감 초과";
                }
            } else if ("EC".equals(effectiveDeductType)) {
                if (deductDate.equals(todayStr) && nowHour >= 11) {
                    available = false;
                    reason = "오늘 11시 마감 초과";
                }
            }

            // 약정일별 집계
            String displayDay = "99".equals(deductDay) ? "말일" : Integer.parseInt(deductDay) + "일";
            dayCntMap.merge(displayDay, 1, Integer::sum);
            // available이 한 번이라도 true면 가능
            dayAvailMap.merge(displayDay, available, (a, b) -> a || b);
            if (!available && !dayReasonMap.containsKey(displayDay)) {
                dayReasonMap.put(displayDay, reason);
            }
        }

        List<Map<String, Object>> result = new ArrayList<>();
        for (String day : dayCntMap.keySet()) {
            Map<String, Object> row = new HashMap<>();
            row.put("deduct_day",  day);
            row.put("count",       dayCntMap.get(day));
            row.put("available",   dayAvailMap.getOrDefault(day, false));
            row.put("reason",      dayReasonMap.getOrDefault(day, ""));
            result.add(row);
        }
        return result;
    }

    /**
     * 수동 청구 생성 - 선택한 약정일들로 청구 생성
     * send_date = 오늘 (수동 즉시 생성이므로)
     */
    @Transactional
    public Map<String, Object> generateBillingManual(String billingYm, List<String> deductDays, String deductType, String userId) {
        String spjangcd = TenantContext.get();
        YearMonth ym = YearMonth.parse(billingYm, DateTimeFormatter.ofPattern("yyyyMM"));
        String firstDay = ym.atDay(1).format(DateTimeFormatter.ofPattern("yyyyMMdd"));
        String lastDay  = ym.atEndOfMonth().format(DateTimeFormatter.ofPattern("yyyyMMdd"));
        String monthStr = String.valueOf(ym.getMonthValue());
        String todayStr = LocalDate.now().format(DateTimeFormatter.ofPattern("yyyyMMdd"));
        String effectiveDeductType = deductType != null ? deductType : "EB";
        int nowHour = java.time.LocalTime.now().getHour();

        // 선택한 약정일 목록 (말일 → 99 변환)
        List<String> normalizedDays = deductDays.stream()
                .map(d -> "말일".equals(d) ? "99" : String.format("%02d", Integer.parseInt(d.replace("일", ""))))
                .collect(java.util.stream.Collectors.toList());

        // 대상 납부자 조회 — 이력으로 회원을 막지 않는다 (NOT EXISTS 제거)
        List<Map<String, Object>> members = sqlRunner.getRows("""
    SELECT m.id, m.member_name, m.bank_code, m.bank_account, m.account_holder,
           m.deduct_amount, m.deduct_day, m.pause_start_date, m.pause_end_date
    FROM cms_member m
    WHERE m.spjangcd  = :spjangcd
      AND m.status    = 'ACTIVE'
      AND m.agree_yn  = 'Y'
      AND m.start_date <= :lastDay
      AND m.end_date   >= :firstDay
      AND m.deduct_day = ANY(:deductDays::TEXT[])
      AND (
          m.cycle_type = 'REGULAR'
          OR (m.cycle_type = 'IRREGULAR' AND :monthStr = ANY(STRING_TO_ARRAY(m.cycle_months, ',')))
      )
    ORDER BY m.deduct_day, m.id
    """,
                new MapSqlParameterSource()
                        .addValue("spjangcd",   spjangcd)
                        .addValue("firstDay",   firstDay)
                        .addValue("lastDay",    lastDay)
                        .addValue("monthStr",   monthStr)
                        .addValue("deductDays", normalizedDays.toArray(new String[0])));

        int count = 0, skippedCount = 0;
        int nextSeq = getNextBillingSeqNo(spjangcd, billingYm);

        for (Map<String, Object> m : members) {
            String deductDay  = (String) m.get("deduct_day");
            if (deductDay == null || deductDay.isEmpty()) { skippedCount++; continue; }

            // 중지 기간 체크
            if (isPausedInBillingMonth(m, ym)) { skippedCount++; continue; }

            String deductDate = "99".equals(deductDay) ? lastDay : billingYm + deductDay;
            deductDate = cmsHolidayService.getNextBusinessDay(deductDate);

            // 마감 체크
            if (deductDate.compareTo(todayStr) < 0) { skippedCount++; continue; }
            if ("EB".equals(effectiveDeductType)) {
                String deadlineDay = cmsHolidayService.getPrevBusinessDay(
                        LocalDate.parse(deductDate, DateTimeFormatter.ofPattern("yyyyMMdd"))
                                .minusDays(1).format(DateTimeFormatter.ofPattern("yyyyMMdd")));
                if (deadlineDay.compareTo(todayStr) < 0) { skippedCount++; continue; }
                if (deadlineDay.equals(todayStr) && nowHour >= 17) { skippedCount++; continue; }
            }
            if ("EC".equals(effectiveDeductType) && deductDate.equals(todayStr) && nowHour >= 11) {
                skippedCount++; continue;
            }

            // ⭐ 중복 판정: billing_ym이 아니라 '이번 출금일(deduct_date)'에
            //    유효한 청구(PENDING/REQUESTED/SUCCESS)가 있을 때만 스킵.
            //    FAIL/ERROR/CANCEL은 유효하지 않으므로 재생성 허용.
            Map<String, Object> dup = sqlRunner.getRow("""
            SELECT 1 FROM cms_billing
            WHERE spjangcd    = :spjangcd
              AND member_id   = :memberId
              AND deduct_type = :deductType
              AND deduct_date = :deductDate
              AND status IN ('PENDING','REQUESTED','SUCCESS')
              AND COALESCE(is_recharge, 'N') <> 'Y'
            LIMIT 1
            """,
                    new MapSqlParameterSource()
                            .addValue("spjangcd",   spjangcd)
                            .addValue("memberId",   ((Number) m.get("id")).longValue())
                            .addValue("deductType", effectiveDeductType)
                            .addValue("deductDate", deductDate));
            if (dup != null) { skippedCount++; continue; }

            String billingSeq = billingYm + "-" + String.format("%04d", nextSeq++);

            var ip = new MapSqlParameterSource();
            ip.addValue("spjangcd",      spjangcd);
            ip.addValue("billingYm",     billingYm);
            ip.addValue("billingSeq",    billingSeq);
            ip.addValue("memberId",      ((Number) m.get("id")).longValue());
            ip.addValue("memberName",    m.get("member_name"));
            ip.addValue("bankCode",      m.get("bank_code"));
            ip.addValue("bankAccount",   m.get("bank_account"));
            ip.addValue("accountHolder", m.get("account_holder"));
            ip.addValue("billingAmount", m.get("deduct_amount"));
            ip.addValue("deductDay",     deductDay);
            ip.addValue("deductDate",    deductDate);
            ip.addValue("sendDate",      todayStr);   // 수동 생성 → send_date = 오늘
            ip.addValue("deductType",    effectiveDeductType);
            ip.addValue("userId",        userId);

            sqlRunner.execute("""
        INSERT INTO cms_billing (
            spjangcd, billing_ym, billing_seq,
            member_id, member_name, bank_code, bank_account, account_holder,
            billing_amount, deduct_day, deduct_date, send_date,
            deduct_type, status, _creater_id, _created, _modifier_id, _modified
        ) VALUES (
            :spjangcd, :billingYm, :billingSeq,
            :memberId, :memberName, :bankCode, :bankAccount, :accountHolder,
            :billingAmount, :deductDay, :deductDate, :sendDate,
            :deductType, 'PENDING', :userId, NOW(), :userId, NOW()
        )
        """, ip);
            count++;
        }

        Map<String, Object> result = new HashMap<>();
        result.put("count",        count);
        result.put("skippedCount", skippedCount);
        return result;
    }

    public void updateSendDate(List<Long> billingIds, String actualSendDate) {
        if (billingIds == null || billingIds.isEmpty()) return;
        sqlRunner.execute(/* skip_tenant_check */
                """
                UPDATE cms_billing
                SET send_date    = :sendDate,
                    _modified    = NOW()
                WHERE id = ANY(:ids::BIGINT[])
                  AND status IN ('PENDING', 'REQUESTED')
                """,
                new MapSqlParameterSource()
                        .addValue("sendDate", actualSendDate)
                        .addValue("ids", billingIds.toArray(new Long[0])));
    }

    /**
     * 통장기재내용 접미어 저장.
     * EB21 통장기재내용(16bytes)은 [기관 등록문구 + 접미어] 로 만들어진다.
     * 등록문구는 결제원에 신고된 값이라 바꿀 수 없으므로, 남는 바이트에만 접미어를 넣는다.
     *  - 전송 전(PENDING) 건만 수정 가능. 이미 나간 건은 바꿔도 통장에 반영되지 않는다.
     *  - 빈 값이면 NULL 로 지워 기본 문구만 나가게 한다.
     */
    @Transactional
    public int changePrintSuffix(String ids, String printSuffix) {
        String spjangcd = TenantContext.get();
        List<Long> idList = Arrays.stream(ids.split(","))
                .map(String::trim).map(Long::parseLong).collect(Collectors.toList());

        // ★ 통장기재내용이 한글모드(H)면 숫자·영문·공백도 2바이트(전각)여야 한다.
        //   반각이 섞이면 은행이 불능코드 0087(한글전용 필드에 이외의 값)로 거부한다.
        //   화면에서도 변환하지만, API 직접 호출 등을 대비해 서버에서 한 번 더 강제한다.
        String suffix = StringUtils.hasText(printSuffix) ? toFullWidth(printSuffix.trim()) : null;

        // 기관 등록문구 + 접미어가 16바이트(EUC-KR)를 넘으면 은행에서 잘리거나 불능될 수 있다.
        if (suffix != null) {
            Map<String, Object> cms = sqlRunner.getRow(/* skip_tenant_check */
                    "SELECT cms_description FROM tb_xa012_cms WHERE spjangcd = :spjangcd LIMIT 1",
                    new MapSqlParameterSource("spjangcd", spjangcd));
            String desc = cms != null ? str(cms.get("cms_description")) : "";
            int used = eucKrLength(desc) + eucKrLength(suffix);
            if (used > 16) {
                throw new IllegalArgumentException(
                        "통장기재내용이 16바이트를 초과합니다. (기본문구 " + eucKrLength(desc)
                                + "바이트 + 입력 " + eucKrLength(suffix) + "바이트)");
            }
        }

        return sqlRunner.execute(/* skip_tenant_check */
                """
                UPDATE cms_billing
                SET print_suffix = :suffix,
                    _modified    = NOW()
                WHERE id = ANY(:ids::BIGINT[])
                  AND spjangcd = :spjangcd
                  AND status = 'PENDING'
                """,
                new MapSqlParameterSource()
                        .addValue("ids", idList.toArray(new Long[0]))
                        .addValue("suffix", suffix)
                        .addValue("spjangcd", spjangcd));
    }

    /** 반각 영숫자·공백을 전각으로 변환 (통장기재내용 한글모드 대응) */
    private String toFullWidth(String s) {
        if (s == null || s.isEmpty()) return s;
        StringBuilder sb = new StringBuilder(s.length());
        for (char c : s.toCharArray()) {
            if (c == ' ')                  sb.append('\u3000');
            else if (c >= '!' && c <= '~')  sb.append((char) (c + 0xFEE0));
            else                            sb.append(c);
        }
        return sb.toString();
    }

    /** EUC-KR 기준 바이트 길이 (한글·전각 2, 영숫자 1) */
    private int eucKrLength(String s) {
        if (s == null || s.isEmpty()) return 0;
        try { return s.getBytes("EUC-KR").length; }
        catch (java.io.UnsupportedEncodingException e) { return s.length() * 2; }
    }

    public int changeDeductDate(String ids, String deductDate) {
        String spjangcd = TenantContext.get();
        List<Long> idList = Arrays.stream(ids.split(","))
                .map(String::trim).map(Long::parseLong).collect(Collectors.toList());

        String sendDate = cmsHolidayService.getPrevBusinessDay(
                LocalDate.parse(deductDate, DateTimeFormatter.ofPattern("yyyyMMdd"))
                        .minusDays(1).format(DateTimeFormatter.ofPattern("yyyyMMdd")));

        return sqlRunner.execute(/* skip_tenant_check */
                """
                UPDATE cms_billing
                SET deduct_date = :deductDate,
                    send_date   = :sendDate,
                    _modified   = NOW()
                WHERE id = ANY(:ids::BIGINT[])
                  AND spjangcd = :spjangcd
                  AND status = 'PENDING'
                """,
                new MapSqlParameterSource()
                        .addValue("ids", idList.toArray(new Long[0]))
                        .addValue("deductDate", deductDate)
                        .addValue("sendDate", sendDate)
                        .addValue("spjangcd", spjangcd));
    }


}