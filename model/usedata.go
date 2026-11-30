package model

import (
	"errors"
	"fmt"
	"gorm.io/gorm/clause"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
)

// QuotaData 柱状图数据
type QuotaData struct {
	TokenUsageVersion   int    `json:"token_usage_version" gorm:"not null;default:0"`
	VerifiedCount       int    `json:"verified_count,omitempty" gorm:"not null;default:0"`
	VerifiedRawTokens   int    `json:"verified_raw_tokens,omitempty" gorm:"not null;default:0"`
	VerifiedTotalTokens int    `json:"verified_total_tokens,omitempty" gorm:"not null;default:0"`
	flushID             string `gorm:"-"`
	sealed              bool   `gorm:"-"`
	LegacyCount         int    `json:"legacy_count" gorm:"->;-:migration"`
	Id                  int    `json:"id"`
	UserID              int    `json:"user_id" gorm:"index"`
	Username            string `json:"username" gorm:"index:idx_qdt_model_user_name,priority:2;size:64;default:''"`
	ModelName           string `json:"model_name" gorm:"index:idx_qdt_model_user_name,priority:1;size:64;default:''"`
	CreatedAt           int64  `json:"created_at" gorm:"bigint;index:idx_qdt_created_at,priority:2"`
	UseGroup            string `json:"use_group" gorm:"index;size:64;default:''"`
	TokenID             int    `json:"token_id" gorm:"index;default:0"`
	ChannelID           int    `json:"channel_id" gorm:"index;default:0"`
	NodeName            string `json:"node_name" gorm:"index;size:64;default:''"`
	TokenUsed           int    `json:"token_used" gorm:"default:0"`
	Count               int    `json:"count" gorm:"default:0"`
	Quota               int    `json:"quota" gorm:"default:0"`
}

type QuotaDataLogParams struct {
	RawTokenUsed      *int
	TokenUsageVersion int
	UserID            int
	Username          string
	ModelName         string
	Quota             int
	CreatedAt         int64
	TokenUsed         int
	UseGroup          string
	TokenID           int
	ChannelID         int
	NodeName          string
}

func UpdateQuotaData() {
	for {
		if common.DataExportEnabled {
			common.SysLog(common.LogText("updating dashboard data..."))
			if err := SaveQuotaDataCache(); err != nil {
				common.SysError(err.Error())
			}
		}
		time.Sleep(time.Duration(common.DataExportInterval) * time.Minute)
	}
}

var CacheQuotaData = make(map[string]*QuotaData)
var CacheQuotaDataLock = sync.Mutex{}

func logQuotaDataCache(quotaData *QuotaData) {
	key := fmt.Sprintf("%d\x00%s\x00%s\x00%d\x00%s\x00%d\x00%d\x00%s",
		quotaData.UserID,
		quotaData.Username,
		quotaData.ModelName,
		quotaData.CreatedAt,
		quotaData.UseGroup,
		quotaData.TokenID,
		quotaData.ChannelID,
		quotaData.NodeName,
	)
	count := quotaData.Count
	quota := quotaData.Quota
	tokenUsed := quotaData.TokenUsed
	cachedQuotaData, ok := CacheQuotaData[key]
	if ok {
		cachedQuotaData.Count += count
		cachedQuotaData.Quota += quota
		cachedQuotaData.TokenUsed += tokenUsed
		cachedQuotaData.VerifiedCount += quotaData.VerifiedCount
		cachedQuotaData.VerifiedRawTokens += quotaData.VerifiedRawTokens
		cachedQuotaData.VerifiedTotalTokens += quotaData.VerifiedTotalTokens
		quotaData = cachedQuotaData
	}
	if quotaData.flushID == "" {
		quotaData.flushID = common.GetUUID()
	}
	CacheQuotaData[key] = quotaData
	if err := persistQuotaDataBatch(quotaData); err != nil {
		common.SysError(err.Error())
	}
}

func LogQuotaData(params QuotaDataLogParams) {
	// 只精确到小时
	createdAt := params.CreatedAt - (params.CreatedAt % 3600)
	quotaData := &QuotaData{
		TokenUsageVersion: 0,
		UserID:            params.UserID,
		Username:          params.Username,
		ModelName:         params.ModelName,
		CreatedAt:         createdAt,
		UseGroup:          params.UseGroup,
		TokenID:           params.TokenID,
		ChannelID:         params.ChannelID,
		NodeName:          params.NodeName,
		Count:             1,
		Quota:             params.Quota,
		TokenUsed:         params.TokenUsed,
	}

	if params.TokenUsageVersion == 1 {
		quotaData.VerifiedCount, quotaData.VerifiedTotalTokens = 1, params.TokenUsed
		if params.RawTokenUsed != nil {
			quotaData.TokenUsed = *params.RawTokenUsed
		}
		quotaData.VerifiedRawTokens = quotaData.TokenUsed
	}
	if quotaDataCompatibilityMode.Load() == "rc10" {
		quotaData.UseGroup, quotaData.NodeName = "", ""
		quotaData.TokenID, quotaData.ChannelID = 0, 0
	}
	CacheQuotaDataLock.Lock()
	defer CacheQuotaDataLock.Unlock()
	logQuotaDataCache(quotaData)
}

// SaveQuotaDataCache retains failed immutable batches. A committed receipt makes
// retry after an ambiguous commit harmless, including another replica's flush.
func SaveQuotaDataCache() error {
	CacheQuotaDataLock.Lock()
	defer CacheQuotaDataLock.Unlock()
	keys := make([]string, 0, len(CacheQuotaData))
	for key := range CacheQuotaData {
		keys = append(keys, key)
	}
	var failures []error
	for _, key := range keys {
		data := CacheQuotaData[key]
		if !data.sealed {
			if data.flushID == "" {
				data.flushID = common.GetUUID()
			}
			data.sealed = true
			delete(CacheQuotaData, key)
			key += "\x00" + data.flushID
			CacheQuotaData[key] = data
		}
		if err := persistQuotaDataBatch(data); err != nil {
			failures = append(failures, err)
			continue
		}
		if quotaDataStaged() {
			continue
		}
		if err := applyQuotaDataBatch(data); err != nil {
			failures = append(failures, err)
			continue
		}
		if err := removeQuotaDataBatch(data); err != nil {
			failures = append(failures, err)
			continue
		}
		delete(CacheQuotaData, key)
	}
	if len(failures) > 0 {
		return errors.Join(failures...)
	}
	quotaJournalUnavailable.Store(false)
	return nil
}

func applyQuotaDataBatch(data *QuotaData) error {
	return DB.Transaction(func(tx *gorm.DB) error {
		lock := QuotaDataWriterLock{Id: 1}
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&lock).Error; err != nil {
			return err
		}
		if err := lockForUpdate(tx).First(&lock, 1).Error; err != nil {
			return err
		}
		receipt := QuotaDataBatchReceipt{Id: data.flushID, CreatedAt: common.GetTimestamp()}
		insert := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&receipt)
		if insert.Error != nil {
			return insert.Error
		}
		if insert.RowsAffected == 0 {
			return nil
		}
		var rows []QuotaData
		query := tx.Where("user_id = ? AND username = ? AND model_name = ? AND created_at = ? AND use_group = ? AND token_id = ? AND channel_id = ? AND node_name = ?", data.UserID, data.Username, data.ModelName, data.CreatedAt, data.UseGroup, data.TokenID, data.ChannelID, data.NodeName)
		if err := query.Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) > 1 {
			return errors.New("dashboard bucket is not legacy-writer compatible; migration required")
		}
		if len(rows) == 0 {
			copyData := *data
			copyData.Id = 0
			return tx.Create(&copyData).Error
		}
		return tx.Model(&QuotaData{}).Where("id = ?", rows[0].Id).Updates(map[string]any{
			"count": gorm.Expr("count + ?", data.Count), "quota": gorm.Expr("quota + ?", data.Quota), "token_used": gorm.Expr("token_used + ?", data.TokenUsed),
			"verified_count": gorm.Expr("verified_count + ?", data.VerifiedCount), "verified_raw_tokens": gorm.Expr("verified_raw_tokens + ?", data.VerifiedRawTokens), "verified_total_tokens": gorm.Expr("verified_total_tokens + ?", data.VerifiedTotalTokens),
		}).Error
	})
}

const quotaNormalizedTokens = "token_used - verified_raw_tokens + verified_total_tokens"
const quotaLegacyCount = "case when token_usage_version = 1 then 0 else count - verified_count end"
const quotaReportSums = "sum(" + quotaNormalizedTokens + ") as token_used, min(case when token_usage_version = 1 or count = verified_count then 1 else 0 end) as token_usage_version, sum(" + quotaLegacyCount + ") as legacy_count"

func GetQuotaDataByUsername(username string, startTime int64, endTime int64) (quotaData []*QuotaData, err error) {
	var quotaDatas []*QuotaData
	// 从quota_data表中查询数据
	query, usageSums := quotaDataReport(startTime, endTime, clause.Eq{Column: clause.Column{Table: "quota_data", Name: "username"}, Value: username})
	err = query.
		Select("user_id, username, model_name, created_at, sum(count) as count, sum(quota) as quota, " + usageSums).
		Group("user_id, username, model_name, created_at").
		Find(&quotaDatas).Error
	return quotaDatas, err
}

func GetQuotaDataByUserId(userId int, startTime int64, endTime int64) (quotaData []*QuotaData, err error) {
	var quotaDatas []*QuotaData
	// 从quota_data表中查询数据
	query, usageSums := quotaDataReport(startTime, endTime, clause.Eq{Column: clause.Column{Table: "quota_data", Name: "user_id"}, Value: userId})
	err = query.
		Select("user_id, username, model_name, created_at, sum(count) as count, sum(quota) as quota, " + usageSums).
		Group("user_id, username, model_name, created_at").
		Find(&quotaDatas).Error
	return quotaDatas, err
}

func GetQuotaDataGroupByUser(startTime int64, endTime int64) (quotaData []*QuotaData, err error) {
	var quotaDatas []*QuotaData
	query, usageSums := quotaDataReport(startTime, endTime)
	err = query.
		Select("username, created_at, sum(count) as count, sum(quota) as quota, " + usageSums).
		Group("username, created_at").
		Find(&quotaDatas).Error
	return quotaDatas, err
}

func GetAllQuotaDates(startTime int64, endTime int64, username string) (quotaData []*QuotaData, err error) {
	if username != "" {
		return GetQuotaDataByUsername(username, startTime, endTime)
	}
	var quotaDatas []*QuotaData
	query, usageSums := quotaDataReport(startTime, endTime)
	err = query.Select("model_name, sum(count) as count, sum(quota) as quota, " + usageSums + ", created_at").Group("model_name, created_at").Find(&quotaDatas).Error
	return quotaDatas, err
}
