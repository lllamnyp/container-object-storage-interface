/* Copyright 2021 The Kubernetes Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package bucket

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	kubeerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	fakekubeclientset "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/container-object-storage-interface/client/apis/objectstorage/consts"
	"sigs.k8s.io/container-object-storage-interface/client/apis/objectstorage/v1alpha1"
	fakebucketclientset "sigs.k8s.io/container-object-storage-interface/client/clientset/versioned/fake"
	cosi "sigs.k8s.io/container-object-storage-interface/proto"
	fakespec "sigs.k8s.io/container-object-storage-interface/proto/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

func TestInitializeKubeClient(t *testing.T) {
	client := fakekubeclientset.NewSimpleClientset()

	bl := BucketListener{}
	bl.InitializeKubeClient(client)

	if bl.kubeClient == nil {
		t.Errorf("KubeClient was nil")
	}
}

func TestInitializeBucketClient(t *testing.T) {
	client := fakebucketclientset.NewSimpleClientset()

	bl := BucketListener{}
	bl.InitializeBucketClient(client)

	if bl.bucketClient == nil {
		t.Errorf("BucketClient was nil")
	}
}

func TestInitializeEventRecorder(t *testing.T) {
	eventRecorder := record.NewFakeRecorder(1)

	bl := BucketListener{}
	bl.InitializeEventRecorder(eventRecorder)

	if bl.eventRecorder == nil {
		t.Errorf("BucketClient not initialized, expected not nil")
	}
}

func TestAddWrongProvisioner(t *testing.T) {
	driver := "driver1"
	mpc := struct{ fakespec.FakeProvisionerClient }{}
	mpc.FakeDriverCreateBucket = func(ctx context.Context,
		in *cosi.DriverCreateBucketRequest,
		opts ...grpc.CallOption) (*cosi.DriverCreateBucketResponse, error) {
		t.Errorf("grpc client called")
		return nil, nil
	}

	bl := BucketListener{
		driverName:        driver,
		provisionerClient: &mpc,
	}

	b := v1alpha1.Bucket{
		Spec: v1alpha1.BucketSpec{
			DriverName:      "driver2",
			BucketClassName: "test-bucket",
		},
	}
	ctx := context.TODO()
	err := bl.Add(ctx, &b)
	if err != nil {
		t.Errorf("Error returned: %+v", err)
	}
}

func TestMissingBucketClassName(t *testing.T) {
	driver := "driver1"
	mpc := struct{ fakespec.FakeProvisionerClient }{}
	mpc.FakeDriverCreateBucket = func(ctx context.Context,
		in *cosi.DriverCreateBucketRequest,
		opts ...grpc.CallOption) (*cosi.DriverCreateBucketResponse, error) {
		t.Errorf("grpc client called")
		return nil, nil
	}

	bl := BucketListener{
		driverName:        driver,
		provisionerClient: &mpc,
	}

	b := v1alpha1.Bucket{
		ObjectMeta: metav1.ObjectMeta{
			Name: "testbucket",
		},
		Spec: v1alpha1.BucketSpec{
			DriverName: "driver1",
		},
	}
	ctx := context.TODO()
	err := bl.Add(ctx, &b)
	expectedErr := errors.New("BucketClassName not defined for Bucket testbucket")
	if err == nil || err.Error() != expectedErr.Error() {
		t.Errorf("expecter error: %+v \n returned error: %+v", expectedErr, err)
	}
}

// Test recording events
func TestRecordEvents(t *testing.T) {
	t.Parallel()

	var (
		bucketClass = &v1alpha1.BucketClass{
			ObjectMeta: metav1.ObjectMeta{
				Name: "bucket-class",
			},
		}
		bucketClaim = &v1alpha1.BucketClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name: "bucket-claim",
			},
		}
		bucket = &v1alpha1.Bucket{
			ObjectMeta: metav1.ObjectMeta{
				Name: "bucket",
				Finalizers: []string{
					consts.BucketFinalizer,
				},
			},
			Spec: v1alpha1.BucketSpec{
				DriverName:     "test",
				DeletionPolicy: v1alpha1.DeletionPolicyDelete,
				BucketClaim: &v1.ObjectReference{
					Name: bucketClaim.GetObjectMeta().GetName(),
				},
			},
		}
	)

	for _, tc := range []struct {
		name          string
		expectedEvent string
		cosiObjects   []runtime.Object
		driver        struct{ fakespec.FakeProvisionerClient }
		eventTrigger  func(*testing.T, *BucketListener)
	}{
		{
			name: "BucketClassNameNotDefined",
			expectedEvent: newEvent(
				v1.EventTypeWarning,
				v1alpha1.FailedCreateBucket,
				"BucketClassName not defined for Bucket bucket"),
			eventTrigger: func(t *testing.T, bl *BucketListener) {
				if err := bl.Add(context.TODO(), bucket.DeepCopy()); !errors.Is(err, consts.ErrUndefinedBucketClassName) {
					t.Errorf("expected %v error got %v", consts.ErrUndefinedBucketClassName, err)
				}
			},
			driver: struct{ fakespec.FakeProvisionerClient }{
				FakeProvisionerClient: fakespec.FakeProvisionerClient{
					FakeDriverCreateBucket: func(
						_ context.Context,
						_ *cosi.DriverCreateBucketRequest,
						_ ...grpc.CallOption,
					) (*cosi.DriverCreateBucketResponse, error) {
						panic("should not be reached, bucket class name is not defined")
					},
				},
			},
		},
		{
			name: "BucketClassNotFound",
			expectedEvent: newEvent(
				v1.EventTypeWarning,
				v1alpha1.FailedCreateBucket,
				"bucketclasses.objectstorage.k8s.io \"bucket-class\" not found"),
			eventTrigger: func(t *testing.T, bl *BucketListener) {
				bucket := bucket.DeepCopy()
				bucket.Spec.ExistingBucketID = "existing"
				bucket.Spec.BucketClassName = bucketClass.GetObjectMeta().GetName()

				if err := bl.Add(context.TODO(), bucket); !kubeerrors.IsNotFound(err) {
					t.Errorf("expected Not Found error got %v", err)
				}
			},
			driver: struct{ fakespec.FakeProvisionerClient }{
				FakeProvisionerClient: fakespec.FakeProvisionerClient{
					FakeDriverCreateBucket: func(
						_ context.Context,
						_ *cosi.DriverCreateBucketRequest,
						_ ...grpc.CallOption,
					) (*cosi.DriverCreateBucketResponse, error) {
						panic("should not be reached, bucket class does not exist")
					},
				},
			},
		},
		{
			name: "CreateInternalError",
			expectedEvent: newEvent(
				v1.EventTypeWarning,
				v1alpha1.FailedCreateBucket,
				"failed to create bucket: rpc error: code = Internal desc = internal error test"),
			cosiObjects: []runtime.Object{bucketClass, bucket},
			eventTrigger: func(t *testing.T, bl *BucketListener) {
				bucket := bucket.DeepCopy()
				bucket.Spec.BucketClassName = bucketClass.GetObjectMeta().GetName()

				if err := bl.Add(context.TODO(), bucket); status.Code(errors.Unwrap(err)) != codes.Internal {
					t.Errorf("expected Internal got %v", err)
				}
			},
			driver: struct{ fakespec.FakeProvisionerClient }{
				FakeProvisionerClient: fakespec.FakeProvisionerClient{
					FakeDriverCreateBucket: func(
						_ context.Context,
						_ *cosi.DriverCreateBucketRequest,
						_ ...grpc.CallOption,
					) (*cosi.DriverCreateBucketResponse, error) {
						return nil, status.Error(codes.Internal, "internal error test")
					},
				},
			},
		},
		{
			name: "DeleteInternalError",
			expectedEvent: newEvent(
				v1.EventTypeWarning,
				v1alpha1.FailedDeleteBucket,
				"failed to delete bucket: rpc error: code = Internal desc = internal error test"),
			cosiObjects: []runtime.Object{bucketClaim},
			eventTrigger: func(t *testing.T, bl *BucketListener) {
				bucket := bucket.DeepCopy()
				time, _ := time.Parse(time.DateTime, "2006-01-02 15:04:05")
				bucket.ObjectMeta.DeletionTimestamp = &metav1.Time{Time: time}
				bucket.Status.BucketID = "bucket-id"

				if err := bl.Update(context.TODO(), bucket, bucket); status.Code(errors.Unwrap(err)) != codes.Internal {
					t.Errorf("expected Internal got %v", err)
				}
			},
			driver: struct{ fakespec.FakeProvisionerClient }{
				FakeProvisionerClient: fakespec.FakeProvisionerClient{
					FakeDriverDeleteBucket: func(
						_ context.Context,
						_ *cosi.DriverDeleteBucketRequest,
						_ ...grpc.CallOption,
					) (*cosi.DriverDeleteBucketResponse, error) {
						return nil, status.Error(codes.Internal, "internal error test")
					},
				},
			},
		},
	} {
		tc := tc

		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			client := fakebucketclientset.NewSimpleClientset(tc.cosiObjects...)
			kubeClient := fakekubeclientset.NewSimpleClientset()
			eventRecorder := record.NewFakeRecorder(1)

			listener := NewBucketListener("test", &tc.driver)
			listener.InitializeKubeClient(kubeClient)
			listener.InitializeBucketClient(client)
			listener.InitializeEventRecorder(eventRecorder)

			tc.eventTrigger(t, listener)

			select {
			case event, ok := <-eventRecorder.Events:
				if ok {
					if event != tc.expectedEvent {
						t.Errorf("expected %s got %s", tc.expectedEvent, event)
					}
				} else {
					t.Error("channel closed, no event")
				}
			default:
				t.Errorf("no event after trigger")
			}
		})
	}
}

func newEvent(eventType, reason, message string) string {
	return fmt.Sprintf("%s %s %s", eventType, reason, message)
}

// TestAddDeletedBucket tests that the Add method does not call the driver
func TestAddDeletedBucket(t *testing.T) {
	driver := "driver1"

	mpc := struct{ fakespec.FakeProvisionerClient }{}
	mpc.FakeDriverDeleteBucket = func(
		_ context.Context,
		_ *cosi.DriverDeleteBucketRequest,
		_ ...grpc.CallOption,
	) (*cosi.DriverDeleteBucketResponse, error) {
		t.Fatalf("driver should NOT be called from Add when object has DeletionTimestamp")
		return nil, nil
	}

	now := metav1.Now()
	b := v1alpha1.Bucket{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "testbucket",
			DeletionTimestamp: &now,
			ResourceVersion:   "1",
		},
		Spec: v1alpha1.BucketSpec{
			DriverName:      driver,
			BucketClassName: "ignored",
		},
	}

	client := fakebucketclientset.NewSimpleClientset(&b)

	bl := BucketListener{
		driverName:        driver,
		provisionerClient: &mpc,
	}
	bl.InitializeBucketClient(client)

	if err := bl.Add(context.TODO(), &b); err != nil {
		t.Fatalf("Add returned error for deleted bucket: %v", err)
	}
}

// TestAddSetsBucketClaimBucketName is a regression test for
// https://github.com/kubernetes-sigs/container-object-storage-interface/issues/285
//
// It reproduces the delayed existingBucketName scenario deterministically:
// the BucketClaim's own status has not yet recorded BucketName when the
// sidecar reconciles the Bucket it points to. The sidecar must set
// BucketName alongside BucketReady, since a subsequent BucketClaim
// reconcile short-circuits on BucketReady==true and can never repair it.
func TestAddSetsBucketClaimBucketName(t *testing.T) {
	driver := "driver1"
	namespace := "default"
	bucketName := "existing-bucket"
	claimName := "test-claim"

	bucketClaim := &v1alpha1.BucketClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      claimName,
			Namespace: namespace,
		},
		Spec: v1alpha1.BucketClaimSpec{
			ExistingBucketName: bucketName,
		},
		Status: v1alpha1.BucketClaimStatus{
			BucketName:  "",
			BucketReady: false,
		},
	}

	bucket := &v1alpha1.Bucket{
		ObjectMeta: metav1.ObjectMeta{
			Name: bucketName,
		},
		Spec: v1alpha1.BucketSpec{
			DriverName:      driver,
			BucketClassName: "test-bucket-class",
			BucketClaim: &v1.ObjectReference{
				Name:      claimName,
				Namespace: namespace,
			},
		},
	}

	mpc := struct{ fakespec.FakeProvisionerClient }{}
	mpc.FakeDriverCreateBucket = func(
		_ context.Context,
		_ *cosi.DriverCreateBucketRequest,
		_ ...grpc.CallOption,
	) (*cosi.DriverCreateBucketResponse, error) {
		return &cosi.DriverCreateBucketResponse{BucketId: "backend-bucket-id"}, nil
	}

	client := fakebucketclientset.NewSimpleClientset(bucketClaim, bucket)

	bl := BucketListener{
		driverName:        driver,
		provisionerClient: &mpc,
	}
	bl.InitializeBucketClient(client)

	if err := bl.Add(context.TODO(), bucket); err != nil {
		t.Fatalf("Add returned unexpected error: %v", err)
	}

	got, err := client.ObjectstorageV1alpha1().BucketClaims(namespace).Get(context.TODO(), claimName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to fetch BucketClaim: %v", err)
	}

	if !got.Status.BucketReady {
		t.Errorf("expected BucketClaim.Status.BucketReady to be true, got false")
	}

	if got.Status.BucketName != bucket.Name {
		t.Errorf("expected BucketClaim.Status.BucketName to be %q, got %q", bucket.Name, got.Status.BucketName)
	}
}

func newTestListener(
	t *testing.T,
	driver cosi.ProvisionerClient,
	objects ...runtime.Object,
) (*BucketListener, *fakebucketclientset.Clientset) {
	t.Helper()

	client := fakebucketclientset.NewSimpleClientset(objects...)
	listener := NewBucketListener("driver1", driver)
	listener.InitializeKubeClient(fakekubeclientset.NewSimpleClientset())
	listener.InitializeBucketClient(client)
	listener.InitializeEventRecorder(record.NewFakeRecorder(10))

	return listener, client
}

func newTestBucket() *v1alpha1.Bucket {
	return &v1alpha1.Bucket{
		ObjectMeta: metav1.ObjectMeta{Name: "testbucket"},
		Spec: v1alpha1.BucketSpec{
			DriverName:      "driver1",
			BucketClassName: "class",
			DeletionPolicy:  v1alpha1.DeletionPolicyDelete,
		},
	}
}

// TestAddPutsFinalizerBeforeCreate checks that the driver is only asked to
// create a bucket once the Bucket carries the finalizer, so that deleting the
// Bucket always reaches DriverDeleteBucket.
func TestAddPutsFinalizerBeforeCreate(t *testing.T) {
	var client *fakebucketclientset.Clientset

	driver := struct{ fakespec.FakeProvisionerClient }{}
	driver.FakeDriverCreateBucket = func(
		ctx context.Context,
		req *cosi.DriverCreateBucketRequest,
		_ ...grpc.CallOption,
	) (*cosi.DriverCreateBucketResponse, error) {
		live, err := client.ObjectstorageV1alpha1().Buckets().Get(ctx, req.GetName(), metav1.GetOptions{})
		if err != nil {
			t.Fatalf("getting bucket: %v", err)
		}
		if !controllerutil.ContainsFinalizer(live, consts.BucketFinalizer) {
			t.Fatalf("DriverCreateBucket called before the finalizer was stored")
		}
		return &cosi.DriverCreateBucketResponse{BucketId: "id-1"}, nil
	}

	bucket := newTestBucket()
	listener, c := newTestListener(t, &driver, bucket)
	client = c

	if err := listener.Add(context.TODO(), bucket); err != nil {
		t.Fatalf("Add: %v", err)
	}

	live, _ := client.ObjectstorageV1alpha1().Buckets().Get(context.TODO(), bucket.Name, metav1.GetOptions{})
	if live.Status.BucketID != "id-1" || !live.Status.BucketReady {
		t.Fatalf("status = %+v, want id-1 and ready", live.Status)
	}
}

// TestAddRetriesConflicts checks that a conflicting write to the Bucket does
// not leave a created bucket without its finalizer or its recorded ID.
func TestAddRetriesConflicts(t *testing.T) {
	driver := struct{ fakespec.FakeProvisionerClient }{}
	driver.FakeDriverCreateBucket = func(
		context.Context,
		*cosi.DriverCreateBucketRequest,
		...grpc.CallOption,
	) (*cosi.DriverCreateBucketResponse, error) {
		return &cosi.DriverCreateBucketResponse{BucketId: "id-2"}, nil
	}

	bucket := newTestBucket()
	listener, client := newTestListener(t, &driver, bucket)

	conflicts := map[string]int{"update": 1, "update/status": 1}
	client.PrependReactor("update", "buckets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		key := "update"
		if action.GetSubresource() == "status" {
			key = "update/status"
		}
		if conflicts[key] > 0 {
			conflicts[key]--
			return true, nil, kubeerrors.NewConflict(v1alpha1.Resource("buckets"), bucket.Name, errors.New("modified"))
		}
		return false, nil, nil
	})

	if err := listener.Add(context.TODO(), bucket); err != nil {
		t.Fatalf("Add: %v", err)
	}

	live, _ := client.ObjectstorageV1alpha1().Buckets().Get(context.TODO(), bucket.Name, metav1.GetOptions{})
	if !controllerutil.ContainsFinalizer(live, consts.BucketFinalizer) || live.Status.BucketID != "id-2" {
		t.Fatalf("finalizers = %v, status = %+v", live.Finalizers, live.Status)
	}
}

// TestAddSkipsBucketBeingDeleted checks that a Bucket whose deletion started
// after the informer saw it is not created in the object storage.
func TestAddSkipsBucketBeingDeleted(t *testing.T) {
	driver := struct{ fakespec.FakeProvisionerClient }{}
	driver.FakeDriverCreateBucket = func(
		context.Context,
		*cosi.DriverCreateBucketRequest,
		...grpc.CallOption,
	) (*cosi.DriverCreateBucketResponse, error) {
		t.Fatalf("DriverCreateBucket called for a Bucket being deleted")
		return nil, nil
	}

	stored := newTestBucket()
	now := metav1.Now()
	stored.DeletionTimestamp = &now
	stored.Finalizers = []string{"other"}

	listener, _ := newTestListener(t, &driver, stored)

	if err := listener.Add(context.TODO(), newTestBucket()); err != nil {
		t.Fatalf("Add: %v", err)
	}
}

// TestDeleteWithoutIDSkipsDriver checks that a Bucket no bucket was ever
// created for is released without calling DriverDeleteBucket.
func TestDeleteWithoutIDSkipsDriver(t *testing.T) {
	driver := struct{ fakespec.FakeProvisionerClient }{}
	driver.FakeDriverDeleteBucket = func(
		context.Context,
		*cosi.DriverDeleteBucketRequest,
		...grpc.CallOption,
	) (*cosi.DriverDeleteBucketResponse, error) {
		t.Fatalf("DriverDeleteBucket called without a bucket ID")
		return nil, nil
	}

	bucket := newTestBucket()
	now := metav1.Now()
	bucket.DeletionTimestamp = &now
	bucket.Finalizers = []string{consts.BucketFinalizer}

	listener, client := newTestListener(t, &driver, bucket)

	if err := listener.Update(context.TODO(), bucket, bucket); err != nil {
		t.Fatalf("Update: %v", err)
	}

	live, err := client.ObjectstorageV1alpha1().Buckets().Get(context.TODO(), bucket.Name, metav1.GetOptions{})
	if err == nil && controllerutil.ContainsFinalizer(live, consts.BucketFinalizer) {
		t.Fatalf("finalizer still present: %v", live.Finalizers)
	}
}

// TestAddRecordsIDBeforeClaimUpdate checks that a bucket the driver created
// keeps its ID for deletion when its BucketClaim is gone by the time the
// sidecar updates it.
func TestAddRecordsIDBeforeClaimUpdate(t *testing.T) {
	var deleted []string

	driver := struct{ fakespec.FakeProvisionerClient }{}
	driver.FakeDriverCreateBucket = func(
		context.Context,
		*cosi.DriverCreateBucketRequest,
		...grpc.CallOption,
	) (*cosi.DriverCreateBucketResponse, error) {
		return &cosi.DriverCreateBucketResponse{BucketId: "id-4"}, nil
	}
	driver.FakeDriverDeleteBucket = func(
		_ context.Context,
		req *cosi.DriverDeleteBucketRequest,
		_ ...grpc.CallOption,
	) (*cosi.DriverDeleteBucketResponse, error) {
		deleted = append(deleted, req.GetBucketId())
		return &cosi.DriverDeleteBucketResponse{}, nil
	}

	bucket := newTestBucket()
	bucket.Spec.BucketClaim = &v1.ObjectReference{Namespace: "ns", Name: "gone"}

	listener, client := newTestListener(t, &driver, bucket)

	if err := listener.Add(context.TODO(), bucket); err == nil {
		t.Fatalf("Add succeeded although the BucketClaim does not exist")
	}

	live, err := client.ObjectstorageV1alpha1().Buckets().Get(context.TODO(), bucket.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("getting bucket: %v", err)
	}
	if live.Status.BucketID != "id-4" || live.Status.BucketReady {
		t.Fatalf("status = %+v, want id-4 recorded and not ready", live.Status)
	}

	now := metav1.Now()
	live.DeletionTimestamp = &now

	// The missing claim fails the rest of deletion here; what matters is
	// that the driver was asked to delete the bucket.
	_ = listener.Update(context.TODO(), live, live)

	if !slices.Equal(deleted, []string{"id-4"}) {
		t.Fatalf("DriverDeleteBucket called with %v, want [id-4]", deleted)
	}
}

// TestDeleteRecoversAnUnrecordedID checks that a bucket the driver created is
// deleted from the object storage although the status write that should
// have recorded its ID failed.
func TestDeleteRecoversAnUnrecordedID(t *testing.T) {
	var created, deleted []string

	driver := struct{ fakespec.FakeProvisionerClient }{}
	driver.FakeDriverCreateBucket = func(
		_ context.Context,
		req *cosi.DriverCreateBucketRequest,
		_ ...grpc.CallOption,
	) (*cosi.DriverCreateBucketResponse, error) {
		created = append(created, req.GetName())
		return &cosi.DriverCreateBucketResponse{BucketId: "id-6"}, nil
	}
	driver.FakeDriverDeleteBucket = func(
		_ context.Context,
		req *cosi.DriverDeleteBucketRequest,
		_ ...grpc.CallOption,
	) (*cosi.DriverDeleteBucketResponse, error) {
		deleted = append(deleted, req.GetBucketId())
		return &cosi.DriverDeleteBucketResponse{}, nil
	}

	bucket := newTestBucket()
	listener, client := newTestListener(t, &driver, bucket)

	client.PrependReactor("update", "buckets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() == "status" {
			return true, nil, kubeerrors.NewInternalError(errors.New("etcd unavailable"))
		}
		return false, nil, nil
	})

	if err := listener.Add(context.TODO(), bucket); err == nil {
		t.Fatalf("Add succeeded although the status write failed")
	}

	live, err := client.ObjectstorageV1alpha1().Buckets().Get(context.TODO(), bucket.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("getting bucket: %v", err)
	}
	if live.Status.BucketID != "" || !controllerutil.ContainsFinalizer(live, consts.BucketFinalizer) {
		t.Fatalf("want a protected Bucket without an ID, got finalizers %v, status %+v", live.Finalizers, live.Status)
	}

	now := metav1.Now()
	live.DeletionTimestamp = &now

	if err := listener.Update(context.TODO(), live, live); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if len(created) != 2 || !slices.Equal(deleted, []string{"id-6"}) {
		t.Fatalf("DriverCreateBucket calls %v, DriverDeleteBucket calls %v; want the ID recovered and id-6 deleted",
			created, deleted)
	}
}

// deletingBucketWithoutID is a Bucket for which DriverCreateBucket was called
// but no ID was stored, being deleted.
func deletingBucketWithoutID() *v1alpha1.Bucket {
	bucket := newTestBucket()
	now := metav1.Now()
	bucket.DeletionTimestamp = &now
	bucket.Finalizers = []string{consts.BucketFinalizer}
	bucket.Annotations = map[string]string{createRequestedAnnotation: "true"}

	return bucket
}

// TestDeleteReleasesABucketTheDriverRefused checks that a Bucket whose bucket
// the driver refuses to create is released without DriverDeleteBucket.
func TestDeleteReleasesABucketTheDriverRefused(t *testing.T) {
	driver := struct{ fakespec.FakeProvisionerClient }{}
	driver.FakeDriverCreateBucket = func(
		context.Context,
		*cosi.DriverCreateBucketRequest,
		...grpc.CallOption,
	) (*cosi.DriverCreateBucketResponse, error) {
		return nil, status.Error(codes.FailedPrecondition, "refused")
	}
	driver.FakeDriverDeleteBucket = func(
		context.Context,
		*cosi.DriverDeleteBucketRequest,
		...grpc.CallOption,
	) (*cosi.DriverDeleteBucketResponse, error) {
		t.Fatalf("DriverDeleteBucket called for a bucket the driver refused to create")
		return nil, nil
	}

	bucket := deletingBucketWithoutID()
	listener, client := newTestListener(t, &driver, bucket)

	if err := listener.Update(context.TODO(), bucket, bucket); err != nil {
		t.Fatalf("Update: %v", err)
	}

	live, err := client.ObjectstorageV1alpha1().Buckets().Get(context.TODO(), bucket.Name, metav1.GetOptions{})
	if err == nil && controllerutil.ContainsFinalizer(live, consts.BucketFinalizer) {
		t.Fatalf("finalizer still present: %v", live.Finalizers)
	}
}

// TestDeleteKeepsTheFinalizerWhileTheIDIsUnknown checks that a Bucket whose
// bucket may exist keeps its finalizer while the driver cannot tell its ID.
func TestDeleteKeepsTheFinalizerWhileTheIDIsUnknown(t *testing.T) {
	driver := struct{ fakespec.FakeProvisionerClient }{}
	driver.FakeDriverCreateBucket = func(
		context.Context,
		*cosi.DriverCreateBucketRequest,
		...grpc.CallOption,
	) (*cosi.DriverCreateBucketResponse, error) {
		return nil, status.Error(codes.Unavailable, "backend down")
	}
	driver.FakeDriverDeleteBucket = func(
		context.Context,
		*cosi.DriverDeleteBucketRequest,
		...grpc.CallOption,
	) (*cosi.DriverDeleteBucketResponse, error) {
		t.Fatalf("DriverDeleteBucket called without a bucket ID")
		return nil, nil
	}

	bucket := deletingBucketWithoutID()
	listener, client := newTestListener(t, &driver, bucket)

	if err := listener.Update(context.TODO(), bucket, bucket); err == nil {
		t.Fatalf("Update succeeded although the bucket's ID is unknown")
	}

	live, err := client.ObjectstorageV1alpha1().Buckets().Get(context.TODO(), bucket.Name, metav1.GetOptions{})
	if err != nil || !controllerutil.ContainsFinalizer(live, consts.BucketFinalizer) {
		t.Fatalf("finalizer dropped while the bucket's ID is unknown: %v, %v", live, err)
	}
}

// TestDeleteFinishesAfterClaimIsGone checks that a Bucket whose final update
// lost a conflict, after its BucketClaim was already released and removed,
// still loses its finalizers instead of failing on the missing claim forever.
func TestDeleteFinishesAfterClaimIsGone(t *testing.T) {
	deletes := 0
	driver := struct{ fakespec.FakeProvisionerClient }{}
	driver.FakeDriverDeleteBucket = func(
		context.Context,
		*cosi.DriverDeleteBucketRequest,
		...grpc.CallOption,
	) (*cosi.DriverDeleteBucketResponse, error) {
		deletes++
		return &cosi.DriverDeleteBucketResponse{}, nil
	}

	bucket := newTestBucket()
	now := metav1.Now()
	bucket.DeletionTimestamp = &now
	bucket.Finalizers = []string{consts.BucketFinalizer}
	bucket.Status.BucketID = "id-3"
	bucket.Spec.BucketClaim = &v1.ObjectReference{Namespace: "ns", Name: "gone"}

	listener, client := newTestListener(t, &driver, bucket)

	conflicted := false
	client.PrependReactor("update", "buckets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if !conflicted && action.GetSubresource() == "" {
			conflicted = true
			return true, nil, kubeerrors.NewConflict(v1alpha1.Resource("buckets"), bucket.Name, errors.New("modified"))
		}
		return false, nil, nil
	})

	if err := listener.Update(context.TODO(), bucket, bucket); err != nil {
		t.Fatalf("Update: %v", err)
	}

	live, err := client.ObjectstorageV1alpha1().Buckets().Get(context.TODO(), bucket.Name, metav1.GetOptions{})
	if err == nil && controllerutil.ContainsFinalizer(live, consts.BucketFinalizer) {
		t.Fatalf("finalizer still present: %v", live.Finalizers)
	}
	if deletes != 1 {
		t.Fatalf("DriverDeleteBucket called %d times, want 1", deletes)
	}
}

// TestDeleteWaitsForAnIDRecordedAfterTheSnapshot checks that deletion running
// on an event older than the write that recorded the bucket's ID keeps the
// finalizer, so the next pass deletes the bucket with that ID.
func TestDeleteWaitsForAnIDRecordedAfterTheSnapshot(t *testing.T) {
	var deleted []string

	driver := struct{ fakespec.FakeProvisionerClient }{}
	driver.FakeDriverDeleteBucket = func(
		_ context.Context,
		req *cosi.DriverDeleteBucketRequest,
		_ ...grpc.CallOption,
	) (*cosi.DriverDeleteBucketResponse, error) {
		deleted = append(deleted, req.GetBucketId())
		return &cosi.DriverDeleteBucketResponse{}, nil
	}

	now := metav1.Now()
	stored := newTestBucket()
	stored.DeletionTimestamp = &now
	stored.Finalizers = []string{consts.BucketFinalizer}
	stored.Status.BucketID = "id-5"

	listener, client := newTestListener(t, &driver, stored)

	conflicted := false
	client.PrependReactor("update", "buckets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if !conflicted && action.GetSubresource() == "" {
			conflicted = true
			return true, nil, kubeerrors.NewConflict(v1alpha1.Resource("buckets"), stored.Name, errors.New("modified"))
		}
		return false, nil, nil
	})

	snapshot := stored.DeepCopy()
	snapshot.Status.BucketID = ""

	if err := listener.Update(context.TODO(), snapshot, snapshot); err == nil {
		t.Fatalf("Update on a snapshot without the stored ID succeeded")
	}

	live, err := client.ObjectstorageV1alpha1().Buckets().Get(context.TODO(), stored.Name, metav1.GetOptions{})
	if err != nil || !controllerutil.ContainsFinalizer(live, consts.BucketFinalizer) {
		t.Fatalf("finalizer dropped before the stored ID reached the driver: %v, %v", live, err)
	}

	if err := listener.Update(context.TODO(), live, live); err != nil {
		t.Fatalf("Update on the stored Bucket: %v", err)
	}
	if !slices.Equal(deleted, []string{"id-5"}) {
		t.Fatalf("DriverDeleteBucket called with %v, want [id-5]", deleted)
	}
}
