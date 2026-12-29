package model

import (
	"errors"
	"fmt"
)

// AlarmAttachment 表示处置告警时上传的照片、视频或文档。文件以 AlarmAttachmentKey 为键存于对象存储中。
type AlarmAttachment struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	ContentType string `json:"contentType"`
	Size        int64  `json:"size"`
	SHA256      string `json:"sha256"`
	UploadedBy  string `json:"uploadedBy"`
	UploadedAt  int64  `json:"uploadedAt"`
}

const (
	AlarmAttachmentBucket = "iot-alarm-attachments"
	// MaxAlarmAttachments 限制单条告警的最大附件数。
	MaxAlarmAttachments = 10
	// MaxAlarmAttachmentSize 限制单个附件的最大字节数。
	MaxAlarmAttachmentSize = 20 << 20
)

var (
	ErrAlarmClosed        error = Invalid("已关闭的告警不能再修改附件")
	ErrTooManyAttachments error = Invalid(fmt.Sprintf("每条告警最多 %d 个附件", MaxAlarmAttachments))
	ErrAttachmentNotFound       = errors.New("附件不存在")
)

// AlarmAttachmentKey 返回告警附件在对象存储中的对象键。
func AlarmAttachmentKey(tenant, alarmID, attachmentID string) string {
	return tenant + "/alarms/" + alarmID + "/" + attachmentID
}

// ObjectRef 标识对象存储中的一个文件。
type ObjectRef struct {
	Bucket string `json:"bucket"`
	Key    string `json:"key"`
}
