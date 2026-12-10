package paramtable

import (
	"context"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
)

const cipherYamlFile = "hook.yaml"

type cipherConfig struct {
	cipherBase *BaseTable

	SoPathGo              ParamItem `refreshable:"false"`
	SoPathCpp             ParamItem `refreshable:"false"`
	DefaultRootKey        ParamItem `refreshable:"true"`
	KmsAwsRoleARN         ParamItem `refreshable:"true"`
	KmsAwsExternalID      ParamItem `refreshable:"true"`
	RotationPeriodInHours ParamItem `refreshable:"true"`
	UpdatePeriodInMinutes ParamItem `refreshable:"true"`
	EnableDiskEncryption  ParamItem `refreshable:"false"`
}

func (c *cipherConfig) init(base *BaseTable) {
	c.cipherBase = base
	mlog.Info(context.TODO(), "init cipher config")

	c.SoPathGo = ParamItem{
		Key:     "cipherPlugin.soPathGo",
		Version: "2.6.1",
	}
	c.SoPathGo.Init(base.mgr)

	c.SoPathCpp = ParamItem{
		Key:     "cipherPlugin.soPathCpp",
		Version: "2.6.1",
	}
	c.SoPathCpp.Init(base.mgr)

	c.DefaultRootKey = ParamItem{
		Key:          "cipherPlugin.kms.defaultKey",
		Version:      "2.6.1",
		FallbackKeys: []string{"cipherPlugin.defaultKmsKeyArn"},
		Sensitivity:  Sensitive,
	}
	c.DefaultRootKey.Init(base.mgr)

	c.KmsAwsRoleARN = ParamItem{
		Key:         "cipherPlugin.kms.credentials.aws.roleARN",
		Version:     "2.6.1",
		Sensitivity: Sensitive,
	}
	c.KmsAwsRoleARN.Init(base.mgr)

	c.KmsAwsExternalID = ParamItem{
		Key:         "cipherPlugin.kms.credentials.aws.externalID",
		Version:     "2.6.1",
		Sensitivity: Sensitive,
	}
	c.KmsAwsExternalID.Init(base.mgr)

	c.RotationPeriodInHours = ParamItem{
		Key:          "cipherPlugin.rotationPeriodInHours",
		Version:      "2.6.1",
		DefaultValue: "8764",
	}
	c.RotationPeriodInHours.Init(base.mgr)

	c.UpdatePeriodInMinutes = ParamItem{
		Key:     "cipherPlugin.updatePeriodInMinutes",
		Version: "2.6.1",
		// The key shipped misspelled in 2.6.1; keep reading the old spelling so
		// an existing hook.yaml / user.yaml override is not silently dropped.
		FallbackKeys: []string{"cipherPlugin.updatePerieldInMinutes"},
		DefaultValue: "60",
	}
	c.UpdatePeriodInMinutes.Init(base.mgr)

	c.EnableDiskEncryption = ParamItem{
		Key:          "cipherPlugin.enableDiskEncryption",
		Version:      "2.6.1",
		DefaultValue: "false",
	}
	c.EnableDiskEncryption.Init(base.mgr)
}

func (c *cipherConfig) Save(key string, value string) error {
	return c.cipherBase.Save(key, value)
}

func (c *cipherConfig) Reset(key string) error {
	return c.cipherBase.Reset(key)
}

func (c *cipherConfig) GetAll() map[string]string {
	configs := c.cipherBase.mgr.GetConfigs()
	// Runtime overrides are stored without dots, and some keys have legacy
	// fallback spellings. Project every explicitly configured cipher param
	// under its canonical dotted key while leaving unset items omitted.
	items := []*ParamItem{
		&c.SoPathGo,
		&c.SoPathCpp,
		&c.DefaultRootKey,
		&c.KmsAwsRoleARN,
		&c.KmsAwsExternalID,
		&c.RotationPeriodInHours,
		&c.UpdatePeriodInMinutes,
		&c.EnableDiskEncryption,
	}
	for _, item := range items {
		for _, key := range append([]string{item.Key}, item.FallbackKeys...) {
			if value, err := c.cipherBase.Load(key); err == nil {
				configs[item.Key] = value
				break
			}
		}
	}
	return configs
}
