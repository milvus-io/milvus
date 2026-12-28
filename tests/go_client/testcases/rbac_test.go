package testcases

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/tests/go_client/base"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

const (
	CollectionObjectType = "Collection"
	GlobalObjectType     = "Global"
	AllObjectName        = "*"
)

// Keep these tests serial in the main test binary. User and role quotas are
// global, and database tests clean up non-default databases in the same shard.
type rbacClient struct {
	*base.MilvusClient
	users map[string]bool
	roles map[string]bool
}

func newRBACClient(t *testing.T, ctx context.Context, dbName string) *rbacClient {
	t.Helper()
	cfg := hp.GetDefaultClientConfig()
	cfg.DBName = dbName
	mc := &rbacClient{
		MilvusClient: hp.CreateMilvusClient(ctx, t, cfg),
		users:        make(map[string]bool),
		roles:        make(map[string]bool),
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		for name := range mc.users {
			assert.NoError(t, mc.MilvusClient.DropUser(cleanupCtx, client.NewDropUserOption(name)))
		}
		for name := range mc.roles {
			// Only force-drop roles we created, including their remaining grants.
			assert.NoError(t, mc.MilvusClient.DropRole(cleanupCtx, client.NewDropRoleOption(name).WithForce(true)))
		}
	})
	return mc
}

func (mc *rbacClient) CreateUser(ctx context.Context, opt client.CreateUserOption) error {
	err := mc.MilvusClient.CreateUser(ctx, opt)
	if err == nil {
		mc.users[opt.Request().GetUsername()] = true
	}
	return err
}

func (mc *rbacClient) DropUser(ctx context.Context, opt client.DropUserOption) error {
	err := mc.MilvusClient.DropUser(ctx, opt)
	if err == nil {
		delete(mc.users, opt.Request().GetUsername())
	}
	return err
}

func (mc *rbacClient) CreateRole(ctx context.Context, opt client.CreateRoleOption) error {
	err := mc.MilvusClient.CreateRole(ctx, opt)
	if err == nil {
		mc.roles[opt.Request().GetEntity().GetName()] = true
	}
	return err
}

func (mc *rbacClient) DropRole(ctx context.Context, opt client.DropRoleOption) error {
	err := mc.MilvusClient.DropRole(ctx, opt)
	if err == nil {
		delete(mc.roles, opt.Request().GetRoleName())
	}
	return err
}

func createRBACDatabase(t *testing.T, ctx context.Context, mc *rbacClient) string {
	t.Helper()
	name := common.GenRandomString("db", 6)
	require.NoError(t, mc.CreateDatabase(ctx, client.NewCreateDatabaseOption(name)))
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		assert.NoError(t, mc.DropDatabase(cleanupCtx, client.NewDropDatabaseOption(name)))
	})
	return name
}

func TestRbacDefault(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := newRBACClient(t, ctx, "")
	_, schema := hp.CollPrepare.CreateCollection(ctx, t, mc.MilvusClient, hp.NewCreateCollectionParams(hp.Int64Vec), hp.TNewFieldsOption(), hp.TNewSchemaOption())

	// create user & list user
	userName := common.GenRandomString("user", 6)
	pwd := common.GenRandomString("pwd", 6)
	userDescription := "go client user description"
	err := mc.CreateUser(ctx, client.NewCreateUserOption(userName, pwd).WithDescription(userDescription))
	common.CheckErr(t, err, true)
	users, err := mc.ListUsers(ctx, client.NewListUserOption())
	common.CheckErr(t, err, true)
	require.Contains(t, users, userName)

	// create role and list role
	roleName := common.GenRandomString("role", 6)
	errRole := mc.CreateRole(ctx, client.NewCreateRoleOption(roleName))
	common.CheckErr(t, errRole, true)
	roles, err := mc.ListRoles(ctx, client.NewListRoleOption())
	common.CheckErr(t, err, true)
	require.Contains(t, roles, roleName)

	// grant role to a user
	errGrant := mc.GrantRole(ctx, client.NewGrantRoleOption(userName, roleName))
	common.CheckErr(t, errGrant, true)

	// create index not permission deny
	mcUser := hp.CreateMilvusClient(ctx, t, &client.ClientConfig{Address: hp.GetAddr(), Username: userName, Password: pwd})
	_, errIndex := mcUser.CreateIndex(ctx, client.NewCreateIndexOption(schema.CollectionName, common.DefaultFloatVecFieldName, index.NewAutoIndex(entity.COSINE)))
	mlog.Info(ctx, "TestRbacDefault", mlog.Err(errIndex))
	common.CheckErr(t, errIndex, false, fmt.Sprintf("permission deny to %s in the `default` database", userName))

	// grant privilege to role
	errGrant = mc.GrantPrivilege(ctx, client.NewGrantPrivilegeOption(roleName, CollectionObjectType, "CreateIndex", AllObjectName))
	common.CheckErr(t, errGrant, true)
	mlog.Info(ctx, "TestRbacDefault", mlog.Err(errGrant))

	// describe role
	role, err := mc.DescribeRole(ctx, client.NewDescribeRoleOption(roleName))
	common.CheckErr(t, err, true)
	require.Equal(t, roleName, role.RoleName)
	expPrivilege := entity.GrantItem{
		Object:     CollectionObjectType,
		ObjectName: AllObjectName,
		RoleName:   roleName,
		Grantor:    hp.GetUser(),
		Privilege:  "CreateIndex",
		DbName:     common.DefaultDb,
	}
	require.ElementsMatch(t, []entity.GrantItem{expPrivilege}, role.Privileges)

	// describe user
	user, err := mc.DescribeUser(ctx, client.NewDescribeUserOption(userName))
	common.CheckErr(t, err, true)
	require.Equal(t, userName, user.UserName)
	require.ElementsMatch(t, []string{roleName}, user.Roles)
	require.Equal(t, userDescription, user.Description)

	// check privilege effect
	require.Eventuallyf(t, func() bool {
		_, errIndex = mcUser.CreateIndex(ctx, client.NewCreateIndexOption(schema.CollectionName, common.DefaultFloatVecFieldName, index.NewAutoIndex(entity.COSINE)))
		return errIndex == nil
	}, time.Second*10, 2*time.Second, "Waiting for permission to take effect timed out")
	_, err = mcUser.LoadCollection(ctx, client.NewLoadCollectionOption(schema.CollectionName))
	common.CheckErr(t, err, false, fmt.Sprintf("permission deny to %s in the `default` database", userName))

	// drop user, role, privilege
	errDrop := mc.DropUser(ctx, client.NewDropUserOption(userName))
	common.CheckErr(t, errDrop, true)
	errRevoke := mc.RevokePrivilege(ctx, client.NewRevokePrivilegeOption(roleName, CollectionObjectType, "CreateIndex", AllObjectName))
	common.CheckErr(t, errRevoke, true)
	errDrop = mc.DropRole(ctx, client.NewDropRoleOption(roleName))
	common.CheckErr(t, errDrop, true)
}

func TestRbacDefaultV2(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := newRBACClient(t, ctx, "")
	_, schema := hp.CollPrepare.CreateCollection(ctx, t, mc.MilvusClient, hp.NewCreateCollectionParams(hp.Int64Vec), hp.TNewFieldsOption(), hp.TNewSchemaOption())

	// create user & list user
	userName := common.GenRandomString("user", 6)
	pwd := common.GenRandomString("pwd", 6)
	err := mc.CreateUser(ctx, client.NewCreateUserOption(userName, pwd))
	common.CheckErr(t, err, true)
	users, err := mc.ListUsers(ctx, client.NewListUserOption())
	common.CheckErr(t, err, true)
	require.Contains(t, users, userName)

	// create role and list role
	roleName := common.GenRandomString("role", 6)
	errRole := mc.CreateRole(ctx, client.NewCreateRoleOption(roleName))
	common.CheckErr(t, errRole, true)
	roles, err := mc.ListRoles(ctx, client.NewListRoleOption())
	common.CheckErr(t, err, true)
	require.Contains(t, roles, roleName)

	// grant role to a user
	errGrant := mc.GrantRole(ctx, client.NewGrantRoleOption(userName, roleName))
	common.CheckErr(t, errGrant, true)

	// describe collection but permission deny
	mcUser := hp.CreateMilvusClient(ctx, t, &client.ClientConfig{Address: hp.GetAddr(), Username: userName, Password: pwd})
	_, errFlush := mcUser.Flush(ctx, client.NewFlushOption(schema.CollectionName))
	mlog.Info(ctx, "TestRbacDefault", mlog.Err(errFlush))
	common.CheckErr(t, errFlush, false, fmt.Sprintf("permission deny to %s in the `default` database", userName))

	// grant privilege to role
	errGrant = mc.GrantPrivilegeV2(ctx, client.NewGrantPrivilegeV2Option(roleName, "CollectionAdmin", AllObjectName))
	common.CheckErr(t, errGrant, true)

	// describe role
	role, err := mc.DescribeRole(ctx, client.NewDescribeRoleOption(roleName))
	common.CheckErr(t, err, true)
	require.Equal(t, roleName, role.RoleName)
	expPrivilege := entity.GrantItem{
		Object:     GlobalObjectType,
		ObjectName: AllObjectName,
		RoleName:   roleName,
		Grantor:    hp.GetUser(),
		Privilege:  "CollectionAdmin",
		DbName:     common.DefaultDb,
	}
	require.ElementsMatch(t, []entity.GrantItem{expPrivilege}, role.Privileges)

	// describe user
	user, err := mc.DescribeUser(ctx, client.NewDescribeUserOption(userName))
	common.CheckErr(t, err, true)
	require.Equal(t, userName, user.UserName)
	require.ElementsMatch(t, []string{roleName}, user.Roles)

	// check privilege effect
	require.Eventuallyf(t, func() bool {
		_, errFlush = mcUser.Flush(ctx, client.NewFlushOption(schema.CollectionName))
		return errFlush == nil
	}, time.Second*10, 2*time.Second, "Waiting for permission to take effect timed out")
	errDb := mcUser.CreateDatabase(ctx, client.NewCreateDatabaseOption("db1"))
	common.CheckErr(t, errDb, false, fmt.Sprintf("PrivilegeCreateDatabase: permission deny to %s in the `*` database", userName))

	// drop user, role, privilege
	errDrop := mc.DropUser(ctx, client.NewDropUserOption(userName))
	common.CheckErr(t, errDrop, true)
	errRevoke := mc.RevokePrivilegeV2(ctx, client.NewRevokePrivilegeV2Option(roleName, "CollectionAdmin", "*"))
	common.CheckErr(t, errRevoke, true)
	errDrop = mc.DropRole(ctx, client.NewDropRoleOption(roleName))
	common.CheckErr(t, errDrop, true)
}

func TestCreateInvalidUser(t *testing.T) {
	// root user & username must contain only numbers, letters and underscores
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := newRBACClient(t, ctx, "")

	invalidUserNames := common.GenInvalidNames()
	invalidUserNames = append(invalidUserNames, common.RootUser)
	// create user & list user
	for _, invalidName := range invalidUserNames {
		mlog.Info(ctx, "name", mlog.String("name", invalidName))
		err := mc.CreateUser(ctx, client.NewCreateUserOption(invalidName, "ccccccc"))
		common.CheckErr(t, err, false,
			"username must contain only numbers, letters, underscores, dots, and hyphens",
			"username must not contain leading or trailing whitespace",
			"username must be not empty", "user already exists",
			"the first character must be a letter",
			"the length of username must be less than 32")
	}

	// user exists
	userName := common.GenRandomString("user", 8)
	err := mc.CreateUser(ctx, client.NewCreateUserOption(userName, common.GenRandomString("p", 6)))
	common.CheckErr(t, err, true)
	err = mc.CreateUser(ctx, client.NewCreateUserOption(userName, common.GenRandomString("p", 6)))
	common.CheckErr(t, err, false, "user already exists")

	// invalid password: range 6 <= value <= 72
	for _, invalidPwd := range []string{
		common.GenRandomString("p", 3),
		common.GenRandomString("p", 72),
	} {
		err := mc.CreateUser(ctx, client.NewCreateUserOption(common.GenRandomString("user", 8), invalidPwd))
		common.CheckErr(t, err, false, "out of range 6 <= value <= 72")
	}
}

func TestCreateUserLimit(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := newRBACClient(t, ctx, "")

	const userNumLimit = 100
	existing, err := mc.ListUsers(ctx, client.NewListUserOption())
	require.NoError(t, err)
	require.Less(t, len(existing), userNumLimit)
	for i := len(existing); i < userNumLimit; i++ {
		err = mc.CreateUser(ctx, client.NewCreateUserOption(common.GenRandomString("user", 10), common.GenRandomString("p", 6)))
		common.CheckErr(t, err, true)
	}

	err = mc.CreateUser(ctx, client.NewCreateUserOption(common.GenRandomString("user", 10), common.GenRandomString("p", 6)))
	common.CheckErr(t, err, false, "unable to add user because the number of users has reached the limit")

	users, errList := mc.ListUsers(ctx, client.NewListUserOption())
	common.CheckErr(t, errList, true)
	require.Equal(t, userNumLimit, len(users))
}

func TestUpdatePassword(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := newRBACClient(t, ctx, "")

	userName := common.GenRandomString("user", 6)
	pwd := common.GenRandomString("pwd", 6)
	newPwd := common.GenRandomString("pwd", 6)
	err := mc.CreateUser(ctx, client.NewCreateUserOption(userName, pwd))
	common.CheckErr(t, err, true)

	updatedDescription := "go client updated user description"
	err = mc.UpdatePassword(ctx, client.NewUpdatePasswordOption(userName, pwd, newPwd).WithDescription(updatedDescription))
	common.CheckErr(t, err, true)

	mcUser := hp.CreateMilvusClient(ctx, t, &client.ClientConfig{Address: hp.GetAddr(), Username: userName, Password: newPwd})
	_, err = mcUser.ListCollections(ctx, client.NewListCollectionOption())
	common.CheckErr(t, err, true)
	user, err := mc.DescribeUser(ctx, client.NewDescribeUserOption(userName))
	common.CheckErr(t, err, true)
	require.Equal(t, updatedDescription, user.Description)

	// update multi times with multi language
	oldPwd := newPwd
	passwords := []string{"中文", "シャオミン", "샤오밍", "ಸೂರ್ಯ", "myPwd@aa.com", "φεγγάρι", "mặt trăng"}
	for i := 0; i < len(passwords); i++ {
		err = mc.UpdatePassword(ctx, client.NewUpdatePasswordOption(userName, oldPwd, passwords[i]))
		common.CheckErr(t, err, true)
		oldPwd = passwords[i]
	}

	mcNewClient := hp.CreateMilvusClient(ctx, t, &client.ClientConfig{Address: hp.GetAddr(), Username: userName, Password: passwords[len(passwords)-1]})
	_, err = mcNewClient.ListCollections(ctx, client.NewListCollectionOption())
	common.CheckErr(t, err, true)
	user, err = mc.DescribeUser(ctx, client.NewDescribeUserOption(userName))
	common.CheckErr(t, err, true)
	require.Equal(t, updatedDescription, user.Description)
}

func TestUpdatePasswordInvalid(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := newRBACClient(t, ctx, "")

	userName := common.GenRandomString("user", 6)
	pwd := common.GenRandomString("pwd", 6)
	newPwd := common.GenRandomString("pwd", 6)
	err := mc.CreateUser(ctx, client.NewCreateUserOption(userName, pwd))
	common.CheckErr(t, err, true)

	err = mc.UpdatePassword(ctx, client.NewUpdatePasswordOption(userName, pwd, ""))
	common.CheckErr(t, err, false, "must update either password or description")

	for _, invalidPwd := range []string{"_", "(mn)", "1   ", "]]", "*&%@"} {
		err := mc.UpdatePassword(ctx, client.NewUpdatePasswordOption(userName, pwd, invalidPwd))
		common.CheckErr(t, err, false,
			"out of range 6 <= value <= 72")
	}
	// not existed user
	err = mc.UpdatePassword(ctx, client.NewUpdatePasswordOption(common.GenRandomString("user", 6), pwd, newPwd))
	common.CheckErr(t, err, false, "old password not correct for")

	// wrong old pwd
	err = mc.UpdatePassword(ctx, client.NewUpdatePasswordOption(userName, newPwd, newPwd))
	common.CheckErr(t, err, false, "old password not correct for")

	// new pwd = old pwd
	err = mc.UpdatePassword(ctx, client.NewUpdatePasswordOption(userName, pwd, pwd))
	common.CheckErr(t, err, true)
}

func TestDropUser(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := newRBACClient(t, ctx, "")

	userName := common.GenRandomString("user", 6)
	pwd := common.GenRandomString("pwd", 6)
	roleName := common.GenRandomString("role", 6)
	err := mc.CreateUser(ctx, client.NewCreateUserOption(userName, pwd))
	common.CheckErr(t, err, true)
	err = mc.CreateRole(ctx, client.NewCreateRoleOption(roleName))
	common.CheckErr(t, err, true)
	err = mc.GrantRole(ctx, client.NewGrantRoleOption(userName, roleName))
	common.CheckErr(t, err, true)
	err = mc.GrantPrivilegeV2(ctx, client.NewGrantPrivilegeV2Option(roleName, "CollectionAdmin", AllObjectName))
	common.CheckErr(t, err, true)

	// drop user that bind with role
	err = mc.DropUser(ctx, client.NewDropUserOption(userName))
	common.CheckErr(t, err, true)

	// drop not existed user
	err = mc.DropUser(ctx, client.NewDropUserOption(userName))
	common.CheckErr(t, err, true)

	// delete root user
	err = mc.DropUser(ctx, client.NewDropUserOption(common.RootUser))
	common.CheckErr(t, err, false, "root user cannot be deleted")
}

func TestCreateRoleLimit(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := newRBACClient(t, ctx, "")

	const roleNumLimit = 100
	existing, err := mc.ListRoles(ctx, client.NewListRoleOption())
	require.NoError(t, err)
	require.Less(t, len(existing), roleNumLimit)
	for i := len(existing); i < roleNumLimit; i++ {
		err = mc.CreateRole(ctx, client.NewCreateRoleOption(common.GenRandomString("role", 10)))
		common.CheckErr(t, err, true)
	}
	err = mc.CreateRole(ctx, client.NewCreateRoleOption(common.GenRandomString("role", 10)))
	common.CheckErr(t, err, false, "unable to create role because the number of roles has reached the limit")

	roles, errList := mc.ListRoles(ctx, client.NewListRoleOption())
	common.CheckErr(t, errList, true)
	require.Equal(t, roleNumLimit, len(roles))
}

func TestCreateInvalidRole(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := newRBACClient(t, ctx, "")

	invalidNames := common.GenInvalidNames()

	// create user & list user
	for _, invalidName := range invalidNames {
		mlog.Info(ctx, "name", mlog.String("name", invalidName))
		err := mc.CreateRole(ctx, client.NewCreateRoleOption(invalidName))
		common.CheckErr(t, err, false,
			"role name can only contain numbers, letters, underscores, and allowed characters ($)",
			"role name should be not empty",
			"the first character of role name must be an underscore or letter",
			"the length of role name must be not greater than limit")
	}

	// role exists
	roleName := common.GenRandomString("role", 4)
	err := mc.CreateRole(ctx, client.NewCreateRoleOption(roleName))
	common.CheckErr(t, err, true)
	err = mc.CreateRole(ctx, client.NewCreateRoleOption(roleName))
	common.CheckErr(t, err, false, "already exists")

	// create admin or public role
	for _, roleName := range []string{common.AdminRole, common.PublicRole} {
		err := mc.CreateRole(ctx, client.NewCreateRoleOption(roleName))
		common.CheckErr(t, err, false, "already exists")
	}
}

func TestDropRoleBindUser(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := newRBACClient(t, ctx, "")

	userName := common.GenRandomString("user", 6)
	err := mc.CreateUser(ctx, client.NewCreateUserOption(userName, common.GenRandomString("pwd", 6)))
	common.CheckErr(t, err, true)

	roleName := common.GenRandomString("role", 6)
	err = mc.CreateRole(ctx, client.NewCreateRoleOption(roleName))
	common.CheckErr(t, err, true)

	err = mc.DropRole(ctx, client.NewDropRoleOption(roleName))
	common.CheckErr(t, err, true)

	// drop not existed role
	err = mc.DropRole(ctx, client.NewDropRoleOption(roleName))
	common.CheckErr(t, err, false, "not found the role, maybe the role isn't existed or internal system error")

	// drop admin or public role
	for _, roleName := range []string{common.AdminRole, common.PublicRole} {
		err = mc.DropRole(ctx, client.NewDropRoleOption(roleName))
		common.CheckErr(t, err, false, "is a default role, which can't be dropped")
	}
}

func TestDropRoleBindPrivilege(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := newRBACClient(t, ctx, "")

	roleName := common.GenRandomString("role", 6)
	err := mc.CreateRole(ctx, client.NewCreateRoleOption(roleName))
	common.CheckErr(t, err, true)

	err = mc.GrantPrivilegeV2(ctx, client.NewGrantPrivilegeV2Option(roleName, "CollectionAdmin", AllObjectName))
	common.CheckErr(t, err, true)

	err = mc.DropRole(ctx, client.NewDropRoleOption(roleName))
	common.CheckErr(t, err, false, "fail to drop the role that it has privileges")

	// revoke privilege -> drop role
	err = mc.RevokePrivilegeV2(ctx, client.NewRevokePrivilegeV2Option(roleName, "CollectionAdmin", AllObjectName))
	common.CheckErr(t, err, true)

	err = mc.DropRole(ctx, client.NewDropRoleOption(roleName))
	common.CheckErr(t, err, true)
}

func TestRoleDescription(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := newRBACClient(t, ctx, "")

	// create role with description -> read back
	roleName := common.GenRandomString("role", 6)
	err := mc.CreateRole(ctx, client.NewCreateRoleOption(roleName).WithDescription("e2e role description"))
	common.CheckErr(t, err, true)
	role, err := mc.DescribeRole(ctx, client.NewDescribeRoleOption(roleName))
	common.CheckErr(t, err, true)
	require.Equal(t, "e2e role description", role.Description)

	// alter description -> read back
	err = mc.AlterRole(ctx, client.NewAlterRoleOption(roleName).WithDescription("updated description"))
	common.CheckErr(t, err, true)
	role, err = mc.DescribeRole(ctx, client.NewDescribeRoleOption(roleName))
	common.CheckErr(t, err, true)
	require.Equal(t, "updated description", role.Description)

	// alter with empty description clears it
	err = mc.AlterRole(ctx, client.NewAlterRoleOption(roleName))
	common.CheckErr(t, err, true)
	role, err = mc.DescribeRole(ctx, client.NewDescribeRoleOption(roleName))
	common.CheckErr(t, err, true)
	require.Empty(t, role.Description)

	// description over limit is rejected on both create and alter
	overLimit := strings.Repeat("a", 1025)
	err = mc.CreateRole(ctx, client.NewCreateRoleOption(common.GenRandomString("role", 6)).WithDescription(overLimit))
	common.CheckErr(t, err, false, "the length of role description must be not greater than limit")
	err = mc.AlterRole(ctx, client.NewAlterRoleOption(roleName).WithDescription(overLimit))
	common.CheckErr(t, err, false, "the length of role description must be not greater than limit")

	// alter a not existed role
	err = mc.AlterRole(ctx, client.NewAlterRoleOption(common.GenRandomString("role", 6)).WithDescription("desc"))
	common.CheckErr(t, err, false, "role not exists")

	// alter builtin roles is not permitted
	for _, builtinRole := range []string{common.AdminRole, common.PublicRole} {
		err = mc.AlterRole(ctx, client.NewAlterRoleOption(builtinRole).WithDescription("desc"))
		common.CheckErr(t, err, false, "can't be altered")
	}
}

func TestDescribeRole(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := newRBACClient(t, ctx, "")

	// describe role that no grants
	roleName := common.GenRandomString("role", 6)
	err := mc.CreateRole(ctx, client.NewCreateRoleOption(roleName))
	common.CheckErr(t, err, true)
	role, err := mc.DescribeRole(ctx, client.NewDescribeRoleOption(roleName))
	common.CheckErr(t, err, true)
	require.Equal(t, &entity.Role{RoleName: roleName, Privileges: []entity.GrantItem{}}, role)

	// describe role that has grants
	err = mc.GrantPrivilegeV2(ctx, client.NewGrantPrivilegeV2Option(roleName, "DatabaseAdmin", AllObjectName))
	common.CheckErr(t, err, true)

	err = mc.GrantPrivilegeV2(ctx, client.NewGrantPrivilegeV2Option(roleName, "ClusterAdmin", AllObjectName).WithDbName(AllObjectName))
	common.CheckErr(t, err, true)

	role, err = mc.DescribeRole(ctx, client.NewDescribeRoleOption(roleName))
	common.CheckErr(t, err, true)
	expRole := &entity.Role{
		RoleName: roleName,
		Privileges: []entity.GrantItem{
			{
				Object:     GlobalObjectType,
				ObjectName: AllObjectName,
				RoleName:   roleName,
				Grantor:    hp.GetUser(),
				Privilege:  "ClusterAdmin",
				DbName:     AllObjectName,
			},
			{
				Object:     GlobalObjectType,
				ObjectName: AllObjectName,
				RoleName:   roleName,
				Grantor:    hp.GetUser(),
				Privilege:  "DatabaseAdmin",
				DbName:     common.DefaultDb,
			},
		},
	}
	require.EqualValues(t, expRole, role)

	// describe a not existed role
	_, err = mc.DescribeRole(ctx, client.NewDescribeRoleOption(common.GenRandomString("role", 6)))
	common.CheckErr(t, err, false, "role not found")
}

// grant v2 use connected db as default db
func TestGrantV2PrivilegeConnectedDb(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := newRBACClient(t, ctx, "")

	// create a user
	userName := common.GenRandomString("user", 6)
	pwd := common.GenRandomString("pwd", 6)
	err := mc.CreateUser(ctx, client.NewCreateUserOption(userName, pwd))
	common.CheckErr(t, err, true)

	// create a database
	dbName := createRBACDatabase(t, ctx, mc)

	// init client with new db
	mcDb := newRBACClient(t, ctx, dbName)

	// create a role
	roleName := common.GenRandomString("role", 6)
	err = mcDb.CreateRole(ctx, client.NewCreateRoleOption(roleName))
	common.CheckErr(t, err, true)

	err = mcDb.GrantPrivilegeV2(ctx, client.NewGrantPrivilegeV2Option(roleName, "CollectionAdmin", AllObjectName))
	common.CheckErr(t, err, true)

	// describe role and check privilege
	role, err := mcDb.DescribeRole(ctx, client.NewDescribeRoleOption(roleName))
	common.CheckErr(t, err, true)
	require.Equal(t, &entity.Role{
		RoleName: roleName,
		Privileges: []entity.GrantItem{
			{
				Object:     GlobalObjectType,
				ObjectName: AllObjectName,
				RoleName:   roleName,
				Grantor:    hp.GetUser(),
				Privilege:  "CollectionAdmin",
				DbName:     dbName,
			},
		},
	}, role)
}

// grant v2 use connected db as default db
func TestGrantV2PrivilegeSpecifyDb(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := newRBACClient(t, ctx, "")

	// create a user
	userName := common.GenRandomString("user", 6)
	pwd := common.GenRandomString("pwd", 6)
	err := mc.CreateUser(ctx, client.NewCreateUserOption(userName, pwd))
	common.CheckErr(t, err, true)

	// create a database
	dbName := createRBACDatabase(t, ctx, mc)

	// create a role
	roleName := common.GenRandomString("role", 6)
	err = mc.CreateRole(ctx, client.NewCreateRoleOption(roleName))
	common.CheckErr(t, err, true)

	err = mc.GrantPrivilegeV2(ctx, client.NewGrantPrivilegeV2Option(roleName, "CollectionAdmin", AllObjectName).WithDbName(dbName))
	common.CheckErr(t, err, true)

	// describe role and check privilege
	role, err := mc.DescribeRole(ctx, client.NewDescribeRoleOption(roleName))
	common.CheckErr(t, err, true)
	require.Equal(t, role, &entity.Role{RoleName: roleName, Privileges: []entity.GrantItem{}})

	roleDb, errDb := mc.DescribeRole(ctx, client.NewDescribeRoleOption(roleName).WithDbName(dbName))
	common.CheckErr(t, errDb, true)
	require.Equal(t, &entity.Role{
		RoleName: roleName,
		Privileges: []entity.GrantItem{
			{
				Object:     GlobalObjectType,
				ObjectName: AllObjectName,
				RoleName:   roleName,
				Grantor:    hp.GetUser(),
				Privilege:  "CollectionAdmin",
				DbName:     dbName,
			},
		},
	}, roleDb)
}

// grant use connected db as default db
func TestGrantPrivilegeConnectedDb(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := newRBACClient(t, ctx, "")

	// create a user
	userName := common.GenRandomString("user", 6)
	pwd := common.GenRandomString("pwd", 6)
	err := mc.CreateUser(ctx, client.NewCreateUserOption(userName, pwd))
	common.CheckErr(t, err, true)

	// create a database
	dbName := createRBACDatabase(t, ctx, mc)

	// init client with new db
	mcDb := newRBACClient(t, ctx, dbName)

	// create a role
	roleName := common.GenRandomString("role", 6)
	err = mcDb.CreateRole(ctx, client.NewCreateRoleOption(roleName))
	common.CheckErr(t, err, true)

	err = mcDb.GrantPrivilege(ctx, client.NewGrantPrivilegeOption(roleName, "Collection", "Insert", "*"))
	common.CheckErr(t, err, true)

	// describe role and check privilege
	role, err := mcDb.DescribeRole(ctx, client.NewDescribeRoleOption(roleName))
	common.CheckErr(t, err, true)
	require.Equal(t, &entity.Role{
		RoleName: roleName,
		Privileges: []entity.GrantItem{
			{
				Object:     CollectionObjectType,
				ObjectName: AllObjectName,
				RoleName:   roleName,
				Grantor:    hp.GetUser(),
				Privilege:  "Insert",
				DbName:     dbName,
			},
		},
	}, role)
}

// grant v2 use connected db as default db
func TestGrantPrivilegeSpecifyDb(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := newRBACClient(t, ctx, "")

	// create a user
	userName := common.GenRandomString("user", 6)
	pwd := common.GenRandomString("pwd", 6)
	err := mc.CreateUser(ctx, client.NewCreateUserOption(userName, pwd))
	common.CheckErr(t, err, true)

	// create a database
	dbName := createRBACDatabase(t, ctx, mc)

	// create a role
	roleName := common.GenRandomString("role", 6)
	err = mc.CreateRole(ctx, client.NewCreateRoleOption(roleName))
	common.CheckErr(t, err, true)

	err = mc.GrantPrivilege(ctx, client.NewGrantPrivilegeOption(roleName, "Collection", "Insert", "*").WithDbName(dbName))
	common.CheckErr(t, err, true)

	// describe role and check privilege
	role, err := mc.DescribeRole(ctx, client.NewDescribeRoleOption(roleName))
	common.CheckErr(t, err, true)
	require.Equal(t, role, &entity.Role{RoleName: roleName, Privileges: []entity.GrantItem{}})

	roleDb, errDb := mc.DescribeRole(ctx, client.NewDescribeRoleOption(roleName).WithDbName(dbName))
	common.CheckErr(t, errDb, true)
	require.Equal(t, &entity.Role{
		RoleName: roleName,
		Privileges: []entity.GrantItem{
			{
				Object:     CollectionObjectType,
				ObjectName: AllObjectName,
				RoleName:   roleName,
				Grantor:    hp.GetUser(),
				Privilege:  "Insert",
				DbName:     dbName,
			},
		},
	}, roleDb)
}

func TestGrantPrivilegeInvalid(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := newRBACClient(t, ctx, "")

	// create a role
	roleName := common.GenRandomString("role", 6)
	err := mc.CreateRole(ctx, client.NewCreateRoleOption(roleName))
	common.CheckErr(t, err, true)

	// grant privilege to a missing role
	missingRole := common.GenRandomString("missing_role", 6)
	err = mc.GrantPrivilege(ctx, client.NewGrantPrivilegeOption(missingRole, "Collection", "Insert", "*"))
	common.CheckErr(t, err, false, fmt.Sprintf("the role %q does not exist", missingRole))
	err = mc.GrantPrivilegeV2(ctx, client.NewGrantPrivilegeV2Option(missingRole, "CollectionAdmin", "*"))
	common.CheckErr(t, err, false, fmt.Sprintf("the role %q does not exist", missingRole))

	// grant privilege to a not existed objectName
	err = mc.GrantPrivilege(ctx, client.NewGrantPrivilegeOption(roleName, "Collection", "Insert", common.GenRandomString("collection", 6)))
	common.CheckErr(t, err, true)
	err = mc.GrantPrivilegeV2(ctx, client.NewGrantPrivilegeV2Option(roleName, "CollectionAdmin", common.GenRandomString("collection", 6)))
	common.CheckErr(t, err, true)

	// grant privilege to a not existed privilege
	err = mc.GrantPrivilege(ctx, client.NewGrantPrivilegeOption(roleName, "Collection", "aaa", "*"))
	common.CheckErr(t, err, false, "not found the privilege name")
	err = mc.GrantPrivilegeV2(ctx, client.NewGrantPrivilegeV2Option(roleName, "aaa", "*"))
	common.CheckErr(t, err, false, "not found the privilege name")

	// grant privilege to a not existed objectType
	err = mc.GrantPrivilege(ctx, client.NewGrantPrivilegeOption(roleName, "aaa", "Insert", "*"))
	common.CheckErr(t, err, false, "the object entity in the request is nil or invalid")

	// grant privilege to a not existed db
	err = mc.GrantPrivilege(ctx, client.NewGrantPrivilegeOption(roleName, "Collection", "Insert", "*").WithDbName(common.GenRandomString("db", 6)))
	common.CheckErr(t, err, true)
	err = mc.GrantPrivilegeV2(ctx, client.NewGrantPrivilegeV2Option(roleName, "CollectionAdmin", "*").WithDbName(common.GenRandomString("db", 6)))
	common.CheckErr(t, err, true)
}

func TestRevokePrivilegeInvalid(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := newRBACClient(t, ctx, "")

	roleName := common.GenRandomString("role", 6)
	err := mc.CreateRole(ctx, client.NewCreateRoleOption(roleName))
	common.CheckErr(t, err, true)

	// revoke privilege to a missing role
	missingRole := common.GenRandomString("missing_role", 6)
	err = mc.RevokePrivilege(ctx, client.NewRevokePrivilegeOption(missingRole, "Collection", "Insert", "*"))
	common.CheckErr(t, err, false, fmt.Sprintf("the role %q does not exist", missingRole))
	err = mc.RevokePrivilegeV2(ctx, client.NewRevokePrivilegeV2Option(missingRole, "CollectionAdmin", "*"))
	common.CheckErr(t, err, false, fmt.Sprintf("the role %q does not exist", missingRole))

	// revoke privilege to a not existed objectName
	err = mc.RevokePrivilege(ctx, client.NewRevokePrivilegeOption(roleName, "Collection", "Insert", "*"))
	common.CheckErr(t, err, true)
	err = mc.RevokePrivilegeV2(ctx, client.NewRevokePrivilegeV2Option(roleName, "CollectionAdmin", common.GenRandomString("collection", 6)))
	common.CheckErr(t, err, true)

	// revoke privilege to a not existed privilege
	err = mc.RevokePrivilege(ctx, client.NewRevokePrivilegeOption(roleName, "Collection", "aaa", "*"))
	common.CheckErr(t, err, false, "not found the privilege name")
	err = mc.RevokePrivilegeV2(ctx, client.NewRevokePrivilegeV2Option(roleName, "aaa", "*"))
	common.CheckErr(t, err, false, "not found the privilege name")

	// revoke privilege to a not existed objectType
	err = mc.RevokePrivilege(ctx, client.NewRevokePrivilegeOption(roleName, "aaa", "Insert", "*"))
	common.CheckErr(t, err, false, "the object entity in the request is nil or invalid")

	// revoke privilege to a not existed db
	err = mc.RevokePrivilege(ctx, client.NewRevokePrivilegeOption(roleName, "Collection", "Insert", "*").WithDbName(common.GenRandomString("db", 6)))
	common.CheckErr(t, err, true)
	err = mc.RevokePrivilegeV2(ctx, client.NewRevokePrivilegeV2Option(roleName, "CollectionAdmin", "*").WithDbName(common.GenRandomString("db", 6)))
	common.CheckErr(t, err, true)
}
