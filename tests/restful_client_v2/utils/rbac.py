def register_cleanup(request, action, payload):
    """Run each cleanup independently and allow an explicit revoke during the test."""
    pending = True

    def cleanup():
        nonlocal pending
        if pending:
            response = action(payload)
            assert response["code"] == 0, (action.__name__, response)
            pending = False

    request.addfinalizer(cleanup)
    return cleanup
