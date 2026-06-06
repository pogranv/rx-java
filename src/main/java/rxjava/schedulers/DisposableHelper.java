package rxjava.schedulers;

import rxjava.core.Disposable;

final class DisposableHelper {
    
    static final Disposable DISPOSED = new Disposable() {
        @Override
        public void dispose() {
        }
        
        @Override
        public boolean isDisposed() {
            return true;
        }
        
        @Override
        public String toString() {
            return "DisposableHelper.DISPOSED";
        }
    };
    
    private DisposableHelper() {
        throw new AssertionError("No instances allowed");
    }
}